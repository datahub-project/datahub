import { beforeEach, describe, expect, it, vi } from 'vitest';

import useVersionSetHead from '@app/entityV2/shared/versioning/useVersionSetHead';
import { renderHook } from '@utils/test-utils/renderHook';

const queryMock = vi.fn();
vi.mock('@graphql/versioning.generated', () => ({
    useGetVersionSetHeadQuery: (options: unknown) => queryMock(options),
}));

vi.mock('@app/useEntityRegistry', () => ({
    useEntityRegistry: () => ({
        getGenericEntityProperties: (_type: string, entity: { isHead?: boolean }) => ({
            versionProperties: { isHead: !!entity.isHead },
        }),
    }),
}));

let snapshotsEnabled = true;
vi.mock('@app/entityV2/shared/versioning/useSnapshotsEnabled', () => ({ default: () => snapshotsEnabled }));

const SET_URN = 'urn:li:versionSet:(abc,DATASET)';

describe('useVersionSetHead', () => {
    beforeEach(() => {
        vi.clearAllMocks();
        snapshotsEnabled = true;
    });

    it('returns the HEAD entity among the results, not the first one', () => {
        queryMock.mockReturnValue({
            data: {
                versionSet: {
                    versionsSearch: {
                        searchResults: [
                            { entity: { urn: 'snapshot', type: 'DATASET', isHead: false } },
                            { entity: { urn: 'head', type: 'DATASET', isHead: true } },
                        ],
                    },
                },
            },
            loading: false,
        });

        const { result } = renderHook(() => useVersionSetHead(SET_URN));

        expect(result.current.head?.urn).toBe('head');
    });

    it('returns no head while there is no data', () => {
        queryMock.mockReturnValue({ data: undefined, loading: true });

        const { result } = renderHook(() => useVersionSetHead(SET_URN));

        expect(result.current.head).toBeUndefined();
        expect(result.current.loading).toBe(true);
    });

    it('skips the query without a version set or when asked to', () => {
        queryMock.mockReturnValue({ data: undefined, loading: false });

        renderHook(() => useVersionSetHead(undefined));
        renderHook(() => useVersionSetHead(SET_URN, true));
        renderHook(() => useVersionSetHead(SET_URN));

        expect(queryMock.mock.calls.map(([options]) => options.skip)).toEqual([true, true, false]);
    });

    it('never queries when snapshots are disabled', () => {
        snapshotsEnabled = false;
        queryMock.mockReturnValue({ data: undefined, loading: false });

        renderHook(() => useVersionSetHead(SET_URN));

        expect(queryMock.mock.calls[0][0].skip).toBe(true);
    });
});
