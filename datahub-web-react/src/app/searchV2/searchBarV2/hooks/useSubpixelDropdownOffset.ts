import { RefObject, useLayoutEffect, useState } from 'react';

/**
 * antd's popup alignment (@rc-component/trigger) floors the popup's offset to whole pixels, so a search bar
 * that lands on a fractional position (e.g. centered in a container of fractional width) gets its dropdown
 * up to 1px to the left of and above it. Returns the CSS `translate` that moves the dropdown back by the
 * dropped fractions, so its edges line up with the search bar.
 */
export default function useSubpixelDropdownOffset(anchorRef: RefObject<HTMLElement | null>, isOpen: boolean) {
    const [translate, setTranslate] = useState<string | undefined>(undefined);

    useLayoutEffect(() => {
        if (!isOpen || !anchorRef.current) return;
        const { left, bottom } = anchorRef.current.getBoundingClientRect();
        const dx = left - Math.floor(left);
        const dy = bottom - Math.floor(bottom);
        setTranslate(dx || dy ? `${dx}px ${dy}px` : undefined);
    }, [anchorRef, isOpen]);

    return translate;
}
