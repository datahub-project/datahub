import { useApolloClient } from '@apollo/client';
import { useCallback } from 'react';

import { useGlossaryEntityData } from '@app/entityV2/shared/GlossaryEntityContext';
import { GLOSSARY_CHILD_COUNT_REFRESH_MS, ROOT_NODES } from '@app/glossaryV2/utils';
import { useReloadableContext } from '@app/sharedV2/reloadableContext/hooks/useReloadableContext';
import { ReloadableKeyTypeNamespace } from '@app/sharedV2/reloadableContext/types';
import { getReloadableKeyType } from '@app/sharedV2/reloadableContext/utils';

import {
    GetGlossaryNodeDocument,
    GetGlossaryNodeQuery,
    GetGlossaryNodeQueryVariables,
} from '@graphql/glossaryNode.generated';
import { DataHubPageModuleType } from '@types';

/** Refreshes the Contents module and the sidebar rows of the groups whose children changed. */
export default function useRefreshGlossaryChildCounts() {
    const client = useApolloClient();
    const { isInGlossaryContext, setUrnsToUpdate } = useGlossaryEntityData();
    const { reloadByKeyType } = useReloadableContext();

    // A group's row sits in its parent's list; the picker's parent chain can be missing or stale, so read it here.
    const getListHoldingGroup = useCallback(
        (groupUrn: string): Promise<string> =>
            client
                .query<GetGlossaryNodeQuery, GetGlossaryNodeQueryVariables>({
                    query: GetGlossaryNodeDocument,
                    variables: { urn: groupUrn },
                    fetchPolicy: 'network-only',
                })
                .then(({ data }) => data?.glossaryNode?.parentNodes?.nodes?.[0]?.urn ?? ROOT_NODES)
                .catch(() => ROOT_NODES),
        [client],
    );

    return useCallback(
        (changedGroupUrns: string[]) => {
            reloadByKeyType(
                [getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.ChildHierarchy)],
                GLOSSARY_CHILD_COUNT_REFRESH_MS,
            );
            if (!isInGlossaryContext || !changedGroupUrns.length) return;
            Promise.all(changedGroupUrns.map(getListHoldingGroup)).then((lists) => {
                const sidebarLists = Array.from(new Set(lists));
                window.setTimeout(
                    () => setUrnsToUpdate((prev) => [...prev, ...sidebarLists]),
                    GLOSSARY_CHILD_COUNT_REFRESH_MS,
                );
            });
        },
        [isInGlossaryContext, reloadByKeyType, setUrnsToUpdate, getListHoldingGroup],
    );
}
