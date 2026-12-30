export interface BrowseItem {
    id: string;
    name: string;
    type: string;
    // Whether the recipe already includes it.
    configured: boolean;
}

export interface ProbeReport {
    supported?: boolean;
    error?: string;
    result?: BrowseItem[];
    truncated?: boolean;
    warnings?: string[];
    failures?: string[];
}

/** Whether a field's value, an ID or a URL with the ID in it, stands for this item. */
function isValueOfItem(value: string, item: BrowseItem) {
    return value.split(/[/?#&=]/).includes(item.id);
}

/**
 * The field's values once the picked items are applied. Values the list does not cover,
 * such as a subfolder's link, are kept, and so is the way an existing value is written.
 */
export function applySelection(
    values: string[],
    items: BrowseItem[],
    selectedIds: Set<string>,
    getValue: (id: string) => string,
): string[] {
    const kept = values
        .map((value) => value?.trim())
        .filter((value) => {
            if (!value) return false;
            const item = items.find((candidate) => isValueOfItem(value, candidate));
            return !item || selectedIds.has(item.id);
        });
    const added = items
        .filter((item) => selectedIds.has(item.id) && !kept.some((value) => isValueOfItem(value, item)))
        .map((item) => getValue(item.id));
    return [...kept, ...added];
}
