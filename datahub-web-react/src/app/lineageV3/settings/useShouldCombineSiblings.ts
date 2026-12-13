import { useCallback, useState } from 'react';

export default function useShouldCombineSiblings(): [boolean, (value: boolean) => void] {
    const [combineSiblings, setCombineSiblings] = useState(loadFromLocalStorage());
    const setter = useCallback((value: boolean) => {
        setCombineSiblings(value);
        saveToLocalStorage(value);
    }, []);

    return [combineSiblings, setter];
}

const COMBINE_SIBLINGS_KEY = 'lineageV2__combineSiblings';

function loadFromLocalStorage(): boolean {
    return localStorage.getItem(COMBINE_SIBLINGS_KEY) === 'true';
}

function saveToLocalStorage(combineSiblings: boolean) {
    localStorage.setItem(COMBINE_SIBLINGS_KEY, String(combineSiblings));
}
