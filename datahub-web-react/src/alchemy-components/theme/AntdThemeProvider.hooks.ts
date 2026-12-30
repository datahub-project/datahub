import { useEffect, useState } from 'react';

const REDUCED_MOTION_QUERY = '(prefers-reduced-motion: reduce)';

function getMediaQueryList(): MediaQueryList | undefined {
    return typeof window === 'undefined' ? undefined : window.matchMedia?.(REDUCED_MOTION_QUERY);
}

export function usePrefersReducedMotion(): boolean {
    const [prefersReducedMotion, setPrefersReducedMotion] = useState(() => !!getMediaQueryList()?.matches);

    useEffect(() => {
        const mediaQueryList = getMediaQueryList();
        const onChange = (event: MediaQueryListEvent) => setPrefersReducedMotion(event.matches);
        mediaQueryList?.addEventListener?.('change', onChange);
        return () => mediaQueryList?.removeEventListener?.('change', onChange);
    }, []);

    return prefersReducedMotion;
}
