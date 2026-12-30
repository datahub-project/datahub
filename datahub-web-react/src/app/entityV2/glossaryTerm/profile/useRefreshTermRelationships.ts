import { useApolloClient } from '@apollo/client';
import { useCallback } from 'react';

import { refreshRelatedTerms } from '@app/entityV2/glossaryTerm/profile/relatedTermsQuery';
import { useRefetch } from '@app/entityV2/shared/EntityContext';
import { useReloadableContext } from '@app/sharedV2/reloadableContext/hooks/useReloadableContext';
import { ReloadableKeyTypeNamespace } from '@app/sharedV2/reloadableContext/types';
import { getReloadableKeyType } from '@app/sharedV2/reloadableContext/utils';

import { DataHubPageModuleType } from '@types';

// Relationships are read from the graph index, which lags the write.
export const TERM_RELATIONSHIP_INDEX_DELAY_MS = 2000;

/** Re-reads a term's relationships in every view once the graph index has the change. */
export default function useRefreshTermRelationships() {
    const client = useApolloClient();
    const refetch = useRefetch();
    const { reloadByKeyType } = useReloadableContext();

    return useCallback(() => {
        window.setTimeout(() => {
            refetch();
            refreshRelatedTerms(client);
            reloadByKeyType([
                getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.RelatedTerms),
            ]);
        }, TERM_RELATIONSHIP_INDEX_DELAY_MS);
    }, [client, refetch, reloadByKeyType]);
}
