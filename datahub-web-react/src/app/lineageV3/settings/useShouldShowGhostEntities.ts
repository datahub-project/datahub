import { useCallback, useState } from 'react';

import { useIgnoreSchemaFieldStatus } from '@app/lineageV3/common';
import { useAppConfig } from '@app/useAppConfig';

import { EntityType } from '@types';

export default function useShouldShowGhostEntities(type: EntityType): [boolean, (value: boolean) => void] {
    const ignoreSchemaFieldStatus = useIgnoreSchemaFieldStatus();
    const adminDefault = useAppConfig().config.featureFlags.lineageShowHiddenEdgesDefault;
    // Derived rather than seeded into state, so the admin default applies once app config finishes loading.
    const [savedValue, setSavedValue] = useState<boolean | null>(loadFromLocalStorage);
    const setter = useCallback((value: boolean) => {
        setSavedValue(value);
        saveToLocalStorage(value);
    }, []);

    if (type === EntityType.SchemaField && ignoreSchemaFieldStatus) {
        return [true, () => {}];
    }
    return [savedValue ?? adminDefault, setter];
}

const SHOW_GHOST_ENTITIES_KEY = 'lineageV2__showGhostEntities';

function loadFromLocalStorage(): boolean | null {
    const value = localStorage.getItem(SHOW_GHOST_ENTITIES_KEY);
    return value === null ? null : value === 'true';
}

function saveToLocalStorage(showGhostEntities: boolean) {
    localStorage.setItem(SHOW_GHOST_ENTITIES_KEY, String(showGhostEntities));
}
