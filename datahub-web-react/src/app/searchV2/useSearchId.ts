import { useRef } from 'react';
import { v4 as uuidv4 } from 'uuid';

/**
 * One id per distinct result list. Keeping the previous id while `key` is unset lets a click
 * during a refetch still join the list that is on screen.
 */
export function useSearchId(key: string | undefined): string | undefined {
    const current = useRef<{ key: string; id: string } | undefined>(undefined);
    if (key !== undefined && current.current?.key !== key) {
        current.current = { key, id: uuidv4() };
    }
    return current.current?.id;
}
