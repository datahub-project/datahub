import { toast } from '@components';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import useResolveVersionParam from '@app/entityV2/shared/versioning/useResolveVersionParam';
import { renderHook } from '@utils/test-utils/renderHook';

const URN = 'urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.events,PROD)';
const SNAPSHOT_URN = 'urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.events_v1,PROD)';

const replace = vi.fn();
let search = '';
let pathname = '/dataset/x';
const locationState = { from: 'somewhere' };
vi.mock('react-router', () => ({
    useHistory: () => ({ replace }),
    useLocation: () => ({ pathname, search, hash: '', state: locationState }),
}));

const resolveQueryMock = vi.fn();
vi.mock('@graphql/versioning.generated', () => ({
    useResolveVersionQuery: (options: unknown) => resolveQueryMock(options),
}));

let snapshotsEnabled = true;
vi.mock('@app/entityV2/shared/versioning/useSnapshotsEnabled', () => ({ default: () => snapshotsEnabled }));

let configLoaded = true;
vi.mock('@app/useAppConfig', () => ({ useIsAppConfigContextLoaded: () => configLoaded }));

vi.mock('@app/useEntityRegistry', () => ({
    useEntityRegistry: () => ({ getEntityUrl: (_type: string, urn: string) => `/entity/${urn}` }),
}));

vi.mock('@components', () => ({ toast: { error: vi.fn() } }));

describe('useResolveVersionParam', () => {
    beforeEach(() => {
        vi.clearAllMocks();
        search = '';
        pathname = '/dataset/x';
        snapshotsEnabled = true;
        configLoaded = true;
        resolveQueryMock.mockReturnValue({ data: undefined, loading: false, error: undefined });
    });

    it('does not query or redirect without a version param', () => {
        renderHook(() => useResolveVersionParam(URN, false));

        expect(resolveQueryMock.mock.calls[0][0].skip).toBe(true);
        expect(replace).not.toHaveBeenCalled();
    });

    it('does not query when snapshotting is disabled', () => {
        search = '?version=2';
        snapshotsEnabled = false;

        renderHook(() => useResolveVersionParam(URN, false));

        expect(resolveQueryMock.mock.calls[0][0].skip).toBe(true);
        expect(replace).not.toHaveBeenCalled();
    });

    it('redirects to the resolved entity when it differs from the current one', () => {
        search = '?version=1';
        resolveQueryMock.mockReturnValue({
            data: { resolveVersion: { urn: SNAPSHOT_URN, type: 'DATASET' } },
            loading: false,
        });

        renderHook(() => useResolveVersionParam(URN, false));

        expect(replace).toHaveBeenCalledWith({ pathname: `/entity/${SNAPSHOT_URN}`, search: '' });
    });

    it('keeps the tab and the other params when it redirects', () => {
        pathname = '/dataset/x/Columns';
        search = '?version=1&highlightedPath=id';
        resolveQueryMock.mockReturnValue({ data: { resolveVersion: { urn: SNAPSHOT_URN, type: 'DATASET' } } });

        renderHook(() => useResolveVersionParam(URN, false));

        expect(replace).toHaveBeenCalledWith({
            pathname: `/entity/${SNAPSHOT_URN}/Columns`,
            search: 'highlightedPath=id',
        });
    });

    it('is pending until the param is handled', () => {
        search = '?version=1';
        expect(renderHook(() => useResolveVersionParam(URN, false)).result.current).toBe(true);

        search = '';
        expect(renderHook(() => useResolveVersionParam(URN, false)).result.current).toBe(false);
    });

    it('is pending while the app config, and so the snapshot flag, is still loading', () => {
        search = '?version=1';
        snapshotsEnabled = false;
        configLoaded = false;
        expect(renderHook(() => useResolveVersionParam(URN, false)).result.current).toBe(true);

        configLoaded = true;
        expect(renderHook(() => useResolveVersionParam(URN, false)).result.current).toBe(false);
    });

    it('ignores the param when skipped', () => {
        search = '?version=1';

        const { result } = renderHook(() => useResolveVersionParam(URN, true));

        expect(resolveQueryMock.mock.calls[0][0].skip).toBe(true);
        expect(result.current).toBe(false);
    });

    it('strips the param without redirecting when the current entity is the resolved one', () => {
        search = '?version=HEAD&tab=Schema';
        resolveQueryMock.mockReturnValue({
            data: { resolveVersion: { urn: URN, type: 'DATASET' } },
            loading: false,
        });

        renderHook(() => useResolveVersionParam(URN, false));

        expect(replace).toHaveBeenCalledWith(
            expect.objectContaining({ pathname: '/dataset/x', search: 'tab=Schema', state: locationState }),
        );
        expect(toast.error).not.toHaveBeenCalled();
    });

    it('shows an error and strips the param when the version is not found', () => {
        search = '?version=nope';
        resolveQueryMock.mockReturnValue({ data: { resolveVersion: null }, loading: false });

        renderHook(() => useResolveVersionParam(URN, false));

        expect(toast.error).toHaveBeenCalledTimes(1);
        expect(replace).toHaveBeenCalledWith(expect.objectContaining({ pathname: '/dataset/x', search: '' }));
    });

    it('shows an error and strips the param when the request fails', () => {
        search = '?version=2';
        resolveQueryMock.mockReturnValue({ data: undefined, loading: false, error: new Error('offline') });

        renderHook(() => useResolveVersionParam(URN, false));

        expect(toast.error).toHaveBeenCalledTimes(1);
        expect(replace).toHaveBeenCalledWith(expect.objectContaining({ search: '' }));
    });
});
