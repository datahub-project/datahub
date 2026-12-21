import { act, waitFor } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { useInfiniteScroll } from '@components/components/InfiniteScrollList/useInfiniteScroll';

import { renderHook } from '@utils/test-utils/renderHook';

const flushPromises = () => new Promise(setImmediate);

// Mock IntersectionObserver
const mockIntersectionObserver = vi.fn((callback) => {
    const observerInstance = {
        observe: (element: Element) => {
            callback([{ isIntersecting: true, target: element }], observerInstance);
        },
        unobserve: vi.fn(),
        disconnect: vi.fn(),
    };
    return observerInstance;
});
global.IntersectionObserver = mockIntersectionObserver as any;

describe('useInfiniteScroll hook', () => {
    const pageSize = 3;

    function createFetchDataMock(dataBatches: unknown[][]) {
        let callCount = 0;
        return vi.fn().mockImplementation(() => {
            const result = dataBatches[callCount] || [];
            callCount++;
            return Promise.resolve(result);
        });
    }

    beforeEach(() => {
        vi.clearAllMocks();
    });

    it('loads initial data on mount', async () => {
        const dataBatches = [[1, 2, 3]];
        const fetchData = createFetchDataMock(dataBatches);

        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));

        expect(result.current.loading).toBe(true);
        expect(result.current.items).toEqual([]);

        await waitFor(() => expect(result.current.loading).toBe(false));

        expect(fetchData).toHaveBeenCalledWith(0, pageSize);
        expect(result.current.items).toEqual([1, 2, 3]);
        expect(result.current.loading).toBe(false);
        expect(result.current.hasMore).toBe(true);
    });

    it('sets hasMore=false when fewer items than pageSize are returned', async () => {
        const dataBatches = [[1, 2]];
        const fetchData = createFetchDataMock(dataBatches);

        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));

        await waitFor(() => expect(result.current.loading).toBe(false));

        expect(result.current.items.length).toBe(2);
        expect(result.current.hasMore).toBe(false);
    });

    it('sets hasMore based on totalItemCount when provided', async () => {
        const totalItemCount = 5;
        const dataBatches = [
            [1, 2, 3],
            [4, 5],
        ];
        const fetchData = createFetchDataMock(dataBatches);

        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize, totalItemCount }));

        act(() => {
            result.current.observerRef.current = document.createElement('div');
        });

        await waitFor(() => expect(result.current.items.length).toBe(5));

        expect(result.current.items.length).toBe(5);
        expect(result.current.hasMore).toBe(false);
    });

    it('does not fetch more when already loading or hasMore is false', async () => {
        const dataBatches = [[1, 2, 3]];
        const fetchData = createFetchDataMock(dataBatches);

        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));

        await waitFor(() => expect(result.current.loading).toBe(false));

        // set hasMore=false to trigger early return
        act(() => {
            result.current.hasMore = false as any;
        });

        await flushPromises();

        expect(fetchData).toHaveBeenCalledTimes(1);
    });

    it('does not crash if fetchData returns non-array', async () => {
        const fetchData = vi.fn(() => Promise.resolve(null as any));
        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));

        await waitFor(() => expect(result.current.loading).toBe(false));

        expect(result.current.items).toEqual([]);
        expect(result.current.hasMore).toBe(true);
    });

    it('prepends a new item correctly and prevents duplicates', async () => {
        const dataBatches = [[1, 2, 3]];
        const fetchData = createFetchDataMock(dataBatches);

        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));

        // Prepend before initial load
        act(() => {
            result.current.prependItem(0);
        });

        await waitFor(() => expect(result.current.items).toEqual([0, 1, 2, 3]));

        expect(result.current.items).toEqual([0, 1, 2, 3]);

        // Attempt to prepend the same item again
        act(() => {
            result.current.prependItem(0);
        });

        expect(result.current.items).toEqual([0, 1, 2, 3]);
    });

    it('does not prepend null or undefined', async () => {
        const fetchData = vi.fn(() => Promise.resolve([1, 2]));
        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));

        await waitFor(() => expect(result.current.loading).toBe(false));

        act(() => {
            result.current.prependItem(undefined as any);
            result.current.prependItem(null as any);
        });

        expect(result.current.items).toEqual([1, 2]);
    });

    it('removes items correctly using predicate', async () => {
        const fetchData = vi.fn(() => Promise.resolve([1, 2, 3]));
        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));

        await waitFor(() => expect(result.current.loading).toBe(false));

        act(() => {
            result.current.removeItem((item) => item === 2);
        });

        expect(result.current.items).toEqual([1, 3]);
    });

    it('updates items correctly using predicate', async () => {
        const fetchData = vi.fn(() => Promise.resolve([1, 2, 3]));
        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));

        await waitFor(() => expect(result.current.loading).toBe(false));

        act(() => {
            result.current.updateItem(99, (item) => item === 2);
        });

        expect(result.current.items).toEqual([1, 99, 3]);
    });

    it('cleans up IntersectionObserver on unmount', async () => {
        const dataBatches = [[1, 2, 3]];
        const fetchData = createFetchDataMock(dataBatches);

        const unobserveMock = vi.fn();
        const disconnectMock = vi.fn();
        const observeMock = vi.fn(function (this: any, element: Element) {
            this.callback([{ isIntersecting: true, target: element }], this);
        });

        const mockIO = vi.fn(function (this: any, callback: IntersectionObserverCallback) {
            this.callback = callback;
            return {
                observe: observeMock.bind(this),
                unobserve: unobserveMock,
                disconnect: disconnectMock,
            };
        });

        global.IntersectionObserver = mockIO as any;

        const { unmount, result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));

        act(() => {
            result.current.observerRef.current = document.createElement('div');
        });

        await waitFor(() => expect(result.current.loading).toBe(false));

        unmount();

        expect(unobserveMock).toHaveBeenCalled();
        expect(disconnectMock).toHaveBeenCalled();
    });

    // A dropdown scaling in, or a collapsed list, has no height, and its sentinel reads as "in view".
    it('does not load more while the list has no height', async () => {
        const fetchData = createFetchDataMock([
            [1, 2, 3],
            [4, 5, 6],
        ]);
        global.IntersectionObserver = vi.fn((callback: IntersectionObserverCallback) => {
            const instance = {
                observe: (element: Element) =>
                    callback([{ isIntersecting: true, target: element }] as any, instance as any),
                unobserve: vi.fn(),
                disconnect: vi.fn(),
            };
            return instance;
        }) as any;

        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }));
        // jsdom lays nothing out, so the sentinel's list measures 0px tall.
        const list = document.createElement('div');
        const sentinel = document.createElement('div');
        list.appendChild(sentinel);
        act(() => {
            result.current.observerRef.current = sentinel;
        });
        await waitFor(() => expect(result.current.loading).toBe(false));
        await act(flushPromises);

        expect(fetchData).toHaveBeenCalledTimes(1);
        expect(result.current.items).toEqual([1, 2, 3]);
    });

    it('exposes observerRef ref object', () => {
        const fetchData = vi.fn(() => Promise.resolve([]));
        const { result } = renderHook(() => useInfiniteScroll({ fetchData }));

        expect(result.current.observerRef).toBeDefined();
        expect(typeof result.current.observerRef).toBe('object');
        expect(result.current.observerRef.current).toBeNull();
    });

    it('resets items and startIndex on resetTrigger', async () => {
        const fetchData = vi.fn(() => Promise.resolve([1, 2, 3]));

        let trigger = 1;
        const { result, rerender } = renderHook(
            ({ resetTrigger }) => useInfiniteScroll({ fetchData, pageSize, resetTrigger }),
            { initialProps: { resetTrigger: trigger } },
        );

        await waitFor(() => expect(result.current.loading).toBe(false));
        expect(result.current.items).toEqual([1, 2, 3]);

        // Trigger reset — clears list then kicks off a fresh fetch
        trigger = 2;
        rerender({ resetTrigger: trigger });
        expect(result.current.items).toEqual([]);
        expect(result.current.hasMore).toBe(true);

        await waitFor(() => expect(result.current.items).toEqual([1, 2, 3]));
        expect(result.current.items).toEqual([1, 2, 3]);
        expect(result.current.loading).toBe(false);
        expect(fetchData).toHaveBeenCalledTimes(2);
    });

    // Regression: under rapid filter/search changes, an in-flight fetch isn't
    // cancelled. Without a generation guard, its results land AFTER reset and
    // append stale rows to the just-cleared list. The hook must drop late
    // resolutions whose generation no longer matches.
    it('discards stale fetch results that resolve after a resetTrigger bump', async () => {
        let resolveFirst: ((items: number[]) => void) | undefined;
        const slowFirstFetch = vi.fn().mockImplementationOnce(
            () =>
                new Promise<number[]>((resolve) => {
                    resolveFirst = resolve;
                }),
        );

        let trigger = 1;
        const { result, rerender } = renderHook(
            ({ resetTrigger }) => useInfiniteScroll({ fetchData: slowFirstFetch, pageSize, resetTrigger }),
            { initialProps: { resetTrigger: trigger } },
        );

        // Fetch is in flight, no items yet.
        expect(result.current.items).toEqual([]);
        expect(result.current.loading).toBe(true);

        // Reset before the in-flight fetch resolves.
        trigger = 2;
        rerender({ resetTrigger: trigger });
        expect(result.current.items).toEqual([]);
        expect(result.current.loading).toBe(false);

        // Stale fetch finally resolves with rows from the OLD filter set.
        await act(async () => {
            resolveFirst?.([99, 100, 101]);
            await flushPromises();
        });

        // Stale rows must be dropped — list stays cleared and not re-toggled.
        expect(result.current.items).toEqual([]);
        expect(result.current.loading).toBe(false);
    });

    it('loads the first page under StrictMode', async () => {
        const fetchData = createFetchDataMock([[1, 2, 3]]);

        const { result } = renderHook(() => useInfiniteScroll({ fetchData, pageSize }), {
            wrapper: React.StrictMode,
        });

        await waitFor(() => expect(result.current.items).toEqual([1, 2, 3]));
        expect(fetchData).toHaveBeenCalledTimes(1);
    });
});
