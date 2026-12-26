import React, { useEffect } from 'react';

import { isCommandKEvent } from '@app/utils/checkIfMac';

export default function useFocusElementByCommandK(ref: React.RefObject<HTMLElement>, disable?: boolean) {
    useEffect(() => {
        if (!disable) {
            const handleKeyDown = (event: KeyboardEvent) => {
                // Without a mounted element (e.g. while the search bar shows a skeleton) leave the key to the browser.
                if (isCommandKEvent(event) && ref.current) {
                    // Browsers on Linux and Windows bind Ctrl+K to their own search box, which steals focus back.
                    event.preventDefault();
                    ref.current.focus();
                }
            };
            document.addEventListener('keydown', handleKeyDown);
            return () => {
                document.removeEventListener('keydown', handleKeyDown);
            };
        }
        return () => null;
    }, [disable, ref]);
}
