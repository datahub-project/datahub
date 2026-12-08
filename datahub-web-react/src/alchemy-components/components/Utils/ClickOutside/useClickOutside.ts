import React, { useCallback, useEffect, useRef } from 'react';

import { ClickOutsideCallback, ClickOutsideOptions } from '@components/components/Utils/ClickOutside/types';

/**
 * Returns an `onPointerDownCapture` handler: put it on a wrapper so clicks anywhere in its React tree,
 * including content it portals elsewhere such as a date picker's calendar, count as inside.
 */
export default function useClickOutside(
    callback: ClickOutsideCallback,
    options: ClickOutsideOptions,
): React.PointerEventHandler {
    const pointerDownInsideRef = useRef(false);

    useEffect(() => {
        const resetPointerDownInside = (): void => {
            pointerDownInsideRef.current = false;
        };

        /**
         * Handles click events outside the wrapper or based on selectors.
         */
        const handleClickOutside = (event: MouseEvent): void => {
            if (pointerDownInsideRef.current) {
                return;
            }

            const target = event.target as HTMLElement;

            const { wrappers, ignoreSelector, ignoreWrapper, outsideSelector } = options;

            const isInsideOfWrappers = wrappers
                ? wrappers.some(
                      (wrapper) => wrapper.current && wrapper.current.contains((event.target as Node) || null),
                  )
                : false;

            // Ignore clicks on elements matching `ignoreSelector`
            if (ignoreSelector && target.closest(ignoreSelector)) {
                return;
            }

            // Trigger `onClickOutside` if the click is on an element matching `outsideSelector`
            if (outsideSelector && target.closest(outsideSelector)) {
                callback(event);
                return;
            }

            // Trigger `onClickOutside` if the click is outside the wrapper
            if (!ignoreWrapper && !isInsideOfWrappers) {
                callback(event);
            }
        };

        // Capture phase, so a click is still seen when its target stops propagation, e.g. React Flow's pane.
        // pointerdown fires before mousedown: the document resets the flag, then React's handler sets it.
        document.addEventListener('pointerdown', resetPointerDownInside, true);
        document.addEventListener('mousedown', handleClickOutside, true);
        return () => {
            document.removeEventListener('pointerdown', resetPointerDownInside, true);
            document.removeEventListener('mousedown', handleClickOutside, true);
        };
    }, [callback, options]);

    return useCallback(() => {
        pointerDownInsideRef.current = true;
    }, []);
}
