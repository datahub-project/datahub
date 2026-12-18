import { act } from '@testing-library/react';
import React from 'react';
import { MemoryRouter, useLocation } from 'react-router';
import { describe, expect, it, vi } from 'vitest';

import resetPageWith from '@app/ingestV2/shared/resetPageWith';
import useUrlParamsPagination from '@app/sharedV2/pagination/useUrlParamsPagination';
import { useUrlQueryParam } from '@app/sharedV2/useUrlQueryParam';
import { renderHook } from '@utils/test-utils/renderHook';

// The real helper reads window.location, which setupTests replaces with a static object; read the
// router's location instead.
vi.mock('@app/sharedV2/updateUrlParam', () => ({
    updateUrlParam: (
        history: { location: { search: string }; replace: (path: string, state?: unknown) => void },
        key: string,
        value: string,
        state?: unknown,
    ) => {
        const params = new URLSearchParams(history.location.search);
        params.set(key, value);
        history.replace(`?${params.toString()}`, state);
    },
}));

type Render = { status?: string; page: number };

function useStatusFilteredList(renders: Render[]) {
    const { page, setPage } = useUrlParamsPagination(25);
    const { value: status, setValue: setStatus } = useUrlQueryParam('lastRunStatus');
    const { search } = useLocation();
    renders.push({ status, page });
    return { page, search, onStatusChange: resetPageWith(setStatus, setPage) };
}

describe('resetPageWith', () => {
    it('goes back to the first page in the same update as the filter change', () => {
        const renders: Render[] = [];
        const wrapper = ({ children }: { children: React.ReactNode }) => (
            <MemoryRouter initialEntries={['/ingestion?page=3']}>{children}</MemoryRouter>
        );
        const { result } = renderHook(() => useStatusFilteredList(renders), { wrapper });
        expect(result.current.page).toBe(3);

        act(() => result.current.onStatusChange('FAILURE'));

        expect(result.current.page).toBe(1);
        const params = new URLSearchParams(result.current.search);
        expect(params.get('page')).toBe('1');
        expect(params.get('lastRunStatus')).toBe('FAILURE');
        // No render pairs the new filter with the old page, which would query that page.
        expect(renders).not.toContainEqual({ status: 'FAILURE', page: 3 });
    });
});
