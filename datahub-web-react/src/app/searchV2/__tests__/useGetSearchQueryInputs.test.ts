import { beforeEach, describe, expect, it, vi } from 'vitest';

import useGetSearchQueryInputs from '@app/searchV2/useGetSearchQueryInputs';
import { renderHook } from '@utils/test-utils/renderHook';

const mocks = vi.hoisted(() => ({
    search: '',
    loaded: true,
    searchTemplatesEnabled: true,
}));

vi.mock('react-router', () => ({
    useLocation: () => ({ pathname: '/search', search: mocks.search }),
}));

vi.mock('@app/useAppConfig', () => ({
    useAppConfig: () => ({
        loaded: mocks.loaded,
        config: {
            searchFlagsConfig: {
                searchTemplatesEnabled: mocks.searchTemplatesEnabled,
            },
        },
    }),
}));

vi.mock('@app/context/useUserContext', () => ({
    useUserContext: () => ({ localState: {} }),
}));

vi.mock('@app/search/context/SearchContext', () => ({
    useSelectedSortOption: () => undefined,
}));

vi.mock('@app/searchV2/sorting/useSortInput', () => ({ default: () => undefined }));

const TEMPLATE = 'urn:li:searchTemplate:override';

describe('useGetSearchQueryInputs search template override', () => {
    beforeEach(() => {
        mocks.search = `?query=orders&searchTemplate=${encodeURIComponent(TEMPLATE)}`;
        mocks.loaded = true;
        mocks.searchTemplatesEnabled = true;
    });

    it('returns the URL template when templates serve searches', () => {
        const { result } = renderHook(() => useGetSearchQueryInputs());

        expect(result.current.searchTemplate).toBe(TEMPLATE);
        expect(result.current.searchTemplateReady).toBe(true);
    });

    it('ignores the URL template unless templates serve searches', () => {
        mocks.searchTemplatesEnabled = false;
        expect(renderHook(() => useGetSearchQueryInputs()).result.current.searchTemplate).toBeUndefined();
    });

    it('is not ready only while a URL template waits for app config', () => {
        mocks.loaded = false;
        expect(renderHook(() => useGetSearchQueryInputs()).result.current.searchTemplateReady).toBe(false);

        mocks.search = '?query=orders';
        const { result } = renderHook(() => useGetSearchQueryInputs());
        expect(result.current.searchTemplateReady).toBe(true);
        expect(result.current.searchTemplate).toBeUndefined();
    });
});
