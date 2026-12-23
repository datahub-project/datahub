import React, { useEffect } from 'react';

import { isCommandKEvent } from '@app/utils/checkIfMac';

export default function useFocusElementByCommandK(ref: React.RefObject<HTMLElement>, disable?: boolean) {
    useEffect(() => {
        if (!disable) {
            const handleKeyDown = (event: KeyboardEvent) => {
                if (isCommandKEvent(event)) {
                    // Browsers on Linux and Windows bind Ctrl+K to their own search box, which steals focus back.
                    event.preventDefault();
                    ref.current?.focus();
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
