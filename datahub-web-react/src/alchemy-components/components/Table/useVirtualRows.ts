import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';

import { TableScrollOptions } from '@components/components/Table/types';

export const DEFAULT_ESTIMATED_ROW_HEIGHT = 48;
export const DEFAULT_OVERSCAN = 8;
// Used until the scroll container has a measurable height (and in jsdom, which has no layout).
const FALLBACK_VIEWPORT_HEIGHT = 600;
// Measured heights within this many px of the cached value are treated as unchanged, so
// sub-pixel rounding can't trigger re-render loops.
const HEIGHT_EPSILON = 0.5;
// A pending scrollToIndex is re-applied at most this many times while nearby rows get measured.
const MAX_SCROLL_CORRECTIONS = 10;
const SMOOTH_SCROLL_MAX_VIEWPORTS = 2;
// While a smooth scroll runs, measured-height corrections must not set scrollTop (that cancels it).
const SMOOTH_SCROLL_SETTLE_MS = 1000;

/** Set on every rendered body row (and expanded-content row) while virtualized; value is the row key. */
export const VIRTUAL_ROW_KEY_ATTRIBUTE = 'data-virtual-row-key';

type Range = { start: number; end: number };

type Args = {
    enabled: boolean;
    /** Keys of every row in display order (tree rows already flattened). */
    rowKeys: string[];
    /** Numeric heights double as the viewport fallback before the container can be measured. */
    height?: number | string;
    estimatedRowHeight: number;
    overscan: number;
    containerRef: React.RefObject<HTMLDivElement>;
    tbodyRef: React.RefObject<HTMLTableSectionElement>;
};

/** Index of the row containing `y` (tbody coordinates): the last i with offsets[i] <= y. */
function findRowAt(offsets: number[], rowCount: number, y: number): number {
    let low = 0;
    let high = rowCount - 1;
    while (low < high) {
        const mid = Math.ceil((low + high) / 2);
        if (offsets[mid] <= y) low = mid;
        else high = mid - 1;
    }
    return low;
}

function sameRange(a: Range, b: Range) {
    return a.start === b.start && a.end === b.end;
}

/**
 * Windowing for a real `<table>`: renders only the rows near the viewport plus spacer rows above
 * and below. Row heights may vary; rendered rows are measured (on every render and via
 * ResizeObserver) and cached by row key, unmeasured rows use `estimatedRowHeight`.
 *
 * Offsets are in tbody coordinates. The sticky header covers the top of the viewport, so the
 * visible tbody band is [scrollTop, scrollTop + viewportHeight - headerHeight].
 */
export function useVirtualRows({
    enabled,
    rowKeys,
    height,
    estimatedRowHeight,
    overscan,
    containerRef,
    tbodyRef,
}: Args) {
    const heightsRef = useRef(new Map<string, number>());
    // Bumped when cached heights change, to re-render with the new offsets.
    const [, setMeasureVersion] = useState(0);
    const scrollTopRef = useRef(0);
    const pendingScrollRef = useRef<{ index: number; align: TableScrollOptions['align']; passes: number } | null>(null);
    const smoothScrollUntilRef = useRef(0);

    const rowCount = rowKeys.length;
    const offsets = new Array<number>(rowCount + 1);
    offsets[0] = 0;
    const keyToIndex = new Map<string, number>();
    for (let i = 0; i < rowCount; i++) {
        offsets[i + 1] = offsets[i] + (heightsRef.current.get(rowKeys[i]) ?? estimatedRowHeight);
        keyToIndex.set(rowKeys[i], i);
    }

    // The callbacks below run outside render (scroll events, observers, the imperative handle),
    // so they read the latest layout through this ref instead of closing over a stale one.
    const latest = useRef({ offsets, rowCount, keyToIndex, overscan, height });
    latest.current = { offsets, rowCount, keyToIndex, overscan, height };

    const getViewport = useCallback(() => {
        const container = containerRef.current;
        const fallback = typeof latest.current.height === 'number' ? latest.current.height : FALLBACK_VIEWPORT_HEIGHT;
        const viewportHeight = container?.clientHeight || fallback;
        const headerHeight = tbodyRef.current?.parentElement
            ? ((tbodyRef.current.parentElement as HTMLTableElement).tHead?.offsetHeight ?? 0)
            : 0;
        // Never let a tall header leave a zero-height band.
        return { viewportHeight, bodyHeight: Math.max(viewportHeight - headerHeight, estimatedRowHeight) };
    }, [containerRef, tbodyRef, estimatedRowHeight]);

    const computeRange = useCallback((): Range => {
        const { offsets: o, rowCount: n, overscan: extra } = latest.current;
        if (n === 0) return { start: 0, end: 0 };
        const { bodyHeight } = getViewport();
        const top = scrollTopRef.current;
        const first = findRowAt(o, n, top);
        const last = findRowAt(o, n, top + bodyHeight);
        return { start: Math.max(0, first - extra), end: Math.min(n, last + 1 + extra) };
    }, [getViewport]);

    const [range, setRange] = useState<Range>(() => (enabled ? computeRange() : { start: 0, end: rowCount }));

    const updateRange = useCallback(() => {
        const next = computeRange();
        setRange((previous) => (sameRange(previous, next) ? previous : next));
    }, [computeRange]);

    const getScrollTarget = useCallback(
        (index: number, align: TableScrollOptions['align'] = 'start'): number | null => {
            const { offsets: o } = latest.current;
            const rowTop = o[index];
            const rowBottom = o[index + 1];
            const { bodyHeight } = getViewport();
            const current = containerRef.current?.scrollTop ?? scrollTopRef.current;
            if (align === 'center') return Math.max(0, rowTop - (bodyHeight - (rowBottom - rowTop)) / 2);
            if (align === 'nearest') {
                if (rowTop < current) return rowTop;
                if (rowBottom > current + bodyHeight) return rowBottom - bodyHeight;
                return null;
            }
            return rowTop;
        },
        [containerRef, getViewport],
    );

    const setScrollTop = useCallback(
        (top: number) => {
            const container = containerRef.current;
            if (!container) return;
            container.scrollTop = Math.max(0, top);
            // Render the destination window now rather than waiting for the scroll event.
            scrollTopRef.current = Math.max(0, top);
            updateRange();
        },
        [containerRef, updateRange],
    );

    const scrollToIndex = useCallback(
        (index: number, options: TableScrollOptions = {}) => {
            const { rowCount: n } = latest.current;
            const container = containerRef.current;
            if (n === 0 || !container) return;
            const clamped = Math.min(Math.max(0, index), n - 1);
            const target = getScrollTarget(clamped, options.align);
            if (target === null) return;
            const { bodyHeight } = getViewport();
            // Smooth-scroll only short hops (e.g. keyboard navigation); a long smooth scroll would
            // render every row on the way and fight the height corrections.
            if (
                options.behavior === 'smooth' &&
                typeof container.scrollTo === 'function' &&
                Math.abs(target - container.scrollTop) <= SMOOTH_SCROLL_MAX_VIEWPORTS * bodyHeight
            ) {
                pendingScrollRef.current = null;
                smoothScrollUntilRef.current = Date.now() + SMOOTH_SCROLL_SETTLE_MS;
                container.scrollTo({ top: target, behavior: 'smooth' });
                return;
            }
            // Rows near the target are usually unmeasured; once they render and get measured the
            // target is recomputed and re-applied (see the layout effect below) until it settles.
            pendingScrollRef.current = { index: clamped, align: options.align, passes: 0 };
            setScrollTop(target);
        },
        [containerRef, getScrollTarget, getViewport, setScrollTop],
    );

    /** Caches the heights of the rendered rows; returns whether any changed. */
    const measure = useCallback((): boolean => {
        const tbody = tbodyRef.current;
        const container = containerRef.current;
        if (!tbody) return false;
        const measured = new Map<string, number>();
        Array.from(tbody.rows).forEach((row) => {
            const key = row.getAttribute(VIRTUAL_ROW_KEY_ATTRIBUTE);
            if (key === null) return;
            measured.set(key, (measured.get(key) ?? 0) + row.getBoundingClientRect().height);
        });

        const { offsets: o, keyToIndex: indexes } = latest.current;
        const scrollTop = container?.scrollTop ?? 0;
        let changed = false;
        let shiftAboveViewport = 0;
        measured.forEach((measuredHeight, key) => {
            if (measuredHeight <= 0) return; // not laid out (hidden, or jsdom)
            const index = indexes.get(key);
            const previous = heightsRef.current.get(key) ?? estimatedRowHeight;
            if (Math.abs(measuredHeight - previous) <= HEIGHT_EPSILON) {
                if (!heightsRef.current.has(key)) heightsRef.current.set(key, measuredHeight);
                return;
            }
            heightsRef.current.set(key, measuredHeight);
            changed = true;
            if (index !== undefined && o[index + 1] <= scrollTop) shiftAboveViewport += measuredHeight - previous;
        });
        if (!changed) return false;

        const isProgrammaticScroll = !!pendingScrollRef.current || Date.now() < smoothScrollUntilRef.current;
        if (container && !isProgrammaticScroll && shiftAboveViewport !== 0) {
            // Rows above the viewport changed size: shift the scroll position by the same amount
            // so the rows the user is looking at don't jump.
            container.scrollTop = scrollTop + shiftAboveViewport;
            scrollTopRef.current = container.scrollTop;
        }
        setMeasureVersion((version) => version + 1);
        return true;
    }, [containerRef, tbodyRef, estimatedRowHeight]);

    // After every render: measure the rows just rendered. Once nothing changed (so this render's
    // offsets are accurate), re-apply a pending scrollToIndex and resync the window.
    useLayoutEffect(() => {
        if (!enabled) return;
        if (measure()) return; // re-renders with the new heights
        const pending = pendingScrollRef.current;
        if (pending) {
            const target = getScrollTarget(Math.min(pending.index, latest.current.rowCount - 1), pending.align);
            const container = containerRef.current;
            pending.passes += 1;
            if (
                container &&
                target !== null &&
                Math.abs(container.scrollTop - target) > HEIGHT_EPSILON &&
                pending.passes < MAX_SCROLL_CORRECTIONS
            ) {
                setScrollTop(target); // renders a new window, which gets measured on the next pass
                return;
            }
            pendingScrollRef.current = null;
        }
        updateRange();
    });

    // Content-driven size changes (late-loading cells, column resizes) and viewport resizes.
    useEffect(() => {
        if (!enabled || typeof ResizeObserver === 'undefined') return undefined;
        const container = containerRef.current;
        const tbody = tbodyRef.current;
        if (!container || !tbody) return undefined;
        const observer = new ResizeObserver(() => {
            measure();
            updateRange();
        });
        observer.observe(container);
        observer.observe(tbody);
        return () => observer.disconnect();
    }, [enabled, containerRef, tbodyRef, measure, updateRange]);

    const onScroll = useCallback(
        (event: React.UIEvent<HTMLElement>) => {
            scrollTopRef.current = event.currentTarget.scrollTop;
            updateRange();
        },
        [updateRange],
    );

    const start = enabled ? Math.min(range.start, rowCount) : 0;
    const end = enabled ? Math.min(Math.max(range.end, start), rowCount) : rowCount;

    return {
        start,
        end,
        topPadding: enabled ? offsets[start] : 0,
        bottomPadding: enabled ? offsets[rowCount] - offsets[end] : 0,
        onScroll,
        scrollToIndex,
    };
}
