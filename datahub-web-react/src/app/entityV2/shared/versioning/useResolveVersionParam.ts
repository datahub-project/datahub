import { toast } from '@components';
import { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory, useLocation } from 'react-router';

import { ENTITY_TAB_NAME_REGEX_PATTERN } from '@app/entityV2/shared/containers/profile/entityData';
import useSnapshotsEnabled from '@app/entityV2/shared/versioning/useSnapshotsEnabled';
import { useIsAppConfigContextLoaded } from '@app/useAppConfig';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useResolveVersionQuery } from '@graphql/versioning.generated';

const VERSION_PARAM = 'version';

/**
 * Opens `?version=<label>` (HEAD, latest or a snapshot label) on a live entity's page: the server resolves the
 * label and the page is replaced by the same tab of that version. Without snapshots the param is left alone.
 *
 * Returns true until the param is handled. The page must not change its own URL before then, or the param is lost.
 */
export default function useResolveVersionParam(urn: string, skip: boolean): boolean {
    const { t } = useTranslation('entity.shared.versioning');
    const history = useHistory();
    const location = useLocation();
    const entityRegistry = useEntityRegistry();
    const snapshotsEnabled = useSnapshotsEnabled();
    const isConfigLoaded = useIsAppConfigContextLoaded();

    const version = new URLSearchParams(location.search).get(VERSION_PARAM);
    const hasVersionParam = !!version && !skip;
    const shouldResolve = snapshotsEnabled && hasVersionParam;

    const { data, error } = useResolveVersionQuery({
        variables: { urn, version: version ?? '' },
        skip: !shouldResolve,
        fetchPolicy: 'network-only',
    });

    useEffect(() => {
        const isResolved = !!data || !!error;
        if (!shouldResolve || !isResolved) return;

        const params = new URLSearchParams(location.search);
        params.delete(VERSION_PARAM);
        const search = params.toString();

        const resolved = data?.resolveVersion;
        if (resolved && resolved.urn !== urn) {
            const tabPath = location.pathname.match(ENTITY_TAB_NAME_REGEX_PATTERN)?.[1];
            const entityUrl = entityRegistry.getEntityUrl(resolved.type, resolved.urn);
            history.replace({ pathname: tabPath ? `${entityUrl}/${tabPath}` : entityUrl, search });
            return;
        }
        if (!resolved) toast.error(t('resolveVersionError', { version }));
        history.replace({ ...location, search });
    }, [shouldResolve, data, error, urn, version, location, history, entityRegistry, t]);

    // Until the config is loaded, it isn't known whether snapshots are on.
    const mayResolve = snapshotsEnabled || !isConfigLoaded;
    return hasVersionParam && mayResolve;
}
