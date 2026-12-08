import { beforeEach, describe, expect, it, vi } from 'vitest';

import { useGetChildDataProductsOfDataProduct } from '@app/entityV2/summary/modules/subDataProducts/useGetChildDataProductsOfDataProduct';
import { renderHook } from '@utils/test-utils/renderHook';

import { useGetSearchResultsForMultipleQuery } from '@graphql/search.generated';
import { EntityType } from '@types';

const PARENT_URN = 'urn:li:dataProduct:parent';
const child = (id: string) => ({ urn: `urn:li:dataProduct:${id}`, type: EntityType.DataProduct });

vi.mock('@graphql/search.generated', () => ({ useGetSearchResultsForMultipleQuery: vi.fn() }));
vi.mock('@app/entityV2/shared/EntityContext', () => ({ useEntityData: () => ({ urn: PARENT_URN }) }));
vi.mock('@app/homeV3/module/context/ModuleContext', () => ({ useModuleContext: () => ({}) }));
vi.mock('@app/useEntityRegistry', () => ({
    useEntityRegistry: () => ({ getGenericEntityProperties: (_type: EntityType, entity: unknown) => entity }),
}));

const refetch = vi.fn();

function mockSearch(children: ReturnType<typeof child>[], total = children.length) {
    vi.mocked(useGetSearchResultsForMultipleQuery).mockReturnValue({
        loading: false,
        data: { searchAcrossEntities: { total, searchResults: children.map((entity) => ({ entity })) } },
        error: undefined,
        refetch,
    } as unknown as ReturnType<typeof useGetSearchResultsForMultipleQuery>);
}

describe('useGetChildDataProductsOfDataProduct', () => {
    beforeEach(() => {
        vi.clearAllMocks();
    });

    it('asks the server for the current children even when a result is cached', () => {
        mockSearch([child('a')]);
        renderHook(() => useGetChildDataProductsOfDataProduct(10));

        const options = vi.mocked(useGetSearchResultsForMultipleQuery).mock.calls[0][0];
        // A child deleted or moved from another page leaves the cached list stale.
        expect(options?.fetchPolicy).toBe('cache-and-network');
        expect(options?.variables?.input.filters).toEqual([{ field: 'parentDataProduct', values: [PARENT_URN] }]);
    });

    it('returns the children and pages through the rest', async () => {
        mockSearch([child('a'), child('b')], 3);
        refetch.mockResolvedValue({ data: { searchAcrossEntities: { searchResults: [{ entity: child('c') }] } } });
        const { result } = renderHook(() => useGetChildDataProductsOfDataProduct(2));

        expect(result.current.total).toBe(3);
        expect(result.current.entities.map((entity) => entity?.urn)).toEqual([child('a').urn, child('b').urn]);
        expect(await result.current.fetchEntities(0, 2)).toEqual([child('a'), child('b')]);
        expect(refetch).not.toHaveBeenCalled();

        expect(await result.current.fetchEntities(2, 2)).toEqual([child('c')]);
        expect(refetch.mock.calls[0][0].input).toMatchObject({ start: 2, count: 2 });
    });
});
