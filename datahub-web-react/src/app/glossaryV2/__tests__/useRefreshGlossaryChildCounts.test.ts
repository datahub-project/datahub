import { ApolloClient, useApolloClient } from '@apollo/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { useGlossaryEntityData } from '@app/entityV2/shared/GlossaryEntityContext';
import useRefreshGlossaryChildCounts from '@app/glossaryV2/useRefreshGlossaryChildCounts';
import { GLOSSARY_CHILD_COUNT_REFRESH_MS, ROOT_NODES } from '@app/glossaryV2/utils';
import { useReloadableContext } from '@app/sharedV2/reloadableContext/hooks/useReloadableContext';
import { ReloadableKeyTypeNamespace } from '@app/sharedV2/reloadableContext/types';
import { getReloadableKeyType } from '@app/sharedV2/reloadableContext/utils';
import { renderHook } from '@utils/test-utils/renderHook';

import { DataHubPageModuleType } from '@types';

vi.mock('@apollo/client', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@apollo/client')>()),
    useApolloClient: vi.fn(),
}));
vi.mock('@app/entityV2/shared/GlossaryEntityContext', () => ({ useGlossaryEntityData: vi.fn() }));
vi.mock('@app/sharedV2/reloadableContext/hooks/useReloadableContext', () => ({ useReloadableContext: vi.fn() }));

type GlossaryEntityData = ReturnType<typeof useGlossaryEntityData>;
type ReloadableContext = ReturnType<typeof useReloadableContext>;

const CONTENTS_MODULE_KEY = getReloadableKeyType(
    ReloadableKeyTypeNamespace.MODULE,
    DataHubPageModuleType.ChildHierarchy,
);

// Each group's parent chain, direct parent first, as the server returns it.
const PARENT_CHAINS: Record<string, string[]> = {
    'urn:li:glossaryNode:topLevel': [],
    'urn:li:glossaryNode:nested': ['urn:li:glossaryNode:outer'],
};

const reloadByKeyType = vi.fn();
const setUrnsToUpdate = vi.fn();
const query = vi.fn();

function renderRefresh(isInGlossaryContext: boolean) {
    vi.mocked(useGlossaryEntityData).mockReturnValue({
        isInGlossaryContext,
        setUrnsToUpdate,
    } as Partial<GlossaryEntityData> as GlossaryEntityData);
    return renderHook(() => useRefreshGlossaryChildCounts()).result.current;
}

/** The sidebar lists queued for refresh by each refresh so far. */
function queuedLists() {
    return setUrnsToUpdate.mock.calls.map(([update]) => (update as (prev: string[]) => string[])([]));
}

beforeEach(() => {
    vi.clearAllMocks();
    vi.useFakeTimers();
    query.mockImplementation(({ variables }) => {
        const chain = PARENT_CHAINS[variables.urn];
        if (!chain) return Promise.reject(new Error('not found'));
        return Promise.resolve({
            data: { glossaryNode: { parentNodes: { nodes: chain.map((urn) => ({ urn })) } } },
        });
    });
    vi.mocked(useApolloClient).mockReturnValue({ query } as Partial<ApolloClient<object>> as ApolloClient<object>);
    vi.mocked(useReloadableContext).mockReturnValue({
        reloadByKeyType,
    } as Partial<ReloadableContext> as ReloadableContext);
});

afterEach(() => {
    vi.useRealTimers();
});

describe('useRefreshGlossaryChildCounts', () => {
    it("refreshes the list holding each changed group's row once search has caught up", async () => {
        const refresh = renderRefresh(true);

        refresh(['urn:li:glossaryNode:topLevel', 'urn:li:glossaryNode:nested']);
        await vi.advanceTimersByTimeAsync(0);

        expect(reloadByKeyType).toHaveBeenCalledWith([CONTENTS_MODULE_KEY], GLOSSARY_CHILD_COUNT_REFRESH_MS);
        expect(setUrnsToUpdate).not.toHaveBeenCalled();
        await vi.advanceTimersByTimeAsync(GLOSSARY_CHILD_COUNT_REFRESH_MS);
        expect(queuedLists()).toEqual([[ROOT_NODES, 'urn:li:glossaryNode:outer']]);
    });

    it('refreshes the top-level list when a group cannot be read', async () => {
        const refresh = renderRefresh(true);

        refresh(['urn:li:glossaryNode:missing']);
        await vi.advanceTimersByTimeAsync(GLOSSARY_CHILD_COUNT_REFRESH_MS);

        expect(queuedLists()).toEqual([[ROOT_NODES]]);
    });

    it('only reloads the Contents module outside the glossary sidebar', async () => {
        const refresh = renderRefresh(false);

        refresh(['urn:li:glossaryNode:nested']);
        await vi.advanceTimersByTimeAsync(GLOSSARY_CHILD_COUNT_REFRESH_MS);

        expect(reloadByKeyType).toHaveBeenCalledTimes(1);
        expect(query).not.toHaveBeenCalled();
        expect(setUrnsToUpdate).not.toHaveBeenCalled();
    });
});
