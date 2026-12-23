import { useRef } from 'react';
import { v4 as uuidv4 } from 'uuid';

/**
 * One id per continuous run of the same key. An undefined key (nothing shown) ends the run, so a
 * key that shows again later, such as a cached list after a loading spinner, gets a new id.
 */
export function useSearchId(key: string | undefined): string | undefined {
    const current = useRef<{ key: string; id: string } | undefined>(undefined);
    if (key === undefined) {
        current.current = undefined;
        return undefined;
    }
    if (current.current?.key !== key) {
        current.current = { key, id: uuidv4() };
    }
    return current.current.id;
}
