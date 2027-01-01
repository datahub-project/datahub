export interface BrowseItem {
    id: string;
    name: string;
    type: string;
    // Whether the recipe already includes it.
    configured: boolean;
    // The listed item this one is inside. Always listed before it.
    parent_id?: string | null;
}

export interface TreeNode {
    item: BrowseItem;
    children: TreeNode[];
}

export interface TreeRow {
    node: TreeNode;
    level: number;
    position: number;
    siblings: number;
    parentId?: string;
}

// `included` is ticked because a parent is; `partial` has something ticked inside it.
export type TickState = 'ticked' | 'included' | 'partial' | 'unticked';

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

/** Items without a listed parent become roots, so a flat list is a tree of roots. */
export function buildTree(items: BrowseItem[]): TreeNode[] {
    const nodes = new Map<string, TreeNode>();
    const roots: TreeNode[] = [];
    items.forEach((item) => {
        const node: TreeNode = { item, children: [] };
        const parent = item.parent_id ? nodes.get(item.parent_id) : undefined;
        (parent?.children ?? roots).push(node);
        nodes.set(item.id, node);
    });
    return roots;
}

/** The nodes whose name matches, with the parents that lead to them. */
export function filterTree(nodes: TreeNode[], search: string): TreeNode[] {
    const text = search.trim().toLowerCase();
    if (!text) return nodes;
    return nodes.flatMap((node) => {
        const children = filterTree(node.children, text);
        const isShown = children.length > 0 || node.item.name.toLowerCase().includes(text);
        return isShown ? [{ ...node, children }] : [];
    });
}

/** The rows on screen, top to bottom. */
export function getRows(
    nodes: TreeNode[],
    isExpanded: (id: string) => boolean,
    level = 1,
    parentId?: string,
): TreeRow[] {
    return nodes.flatMap((node, index) => [
        { node, level, position: index + 1, siblings: nodes.length, parentId },
        ...(isExpanded(node.item.id) ? getRows(node.children, isExpanded, level + 1, node.item.id) : []),
    ]);
}

/** What to open at first: a lone root, and whatever leads to an item the recipe already has. */
export function getInitiallyExpandedIds(roots: TreeNode[]): Set<string> {
    const expanded = new Set<string>();
    const visit = (node: TreeNode): boolean => {
        const leadsToConfigured = node.children.map(visit).some(Boolean);
        if (leadsToConfigured) expanded.add(node.item.id);
        return leadsToConfigured || node.item.configured;
    };
    roots.forEach(visit);
    if (roots.length === 1) expanded.add(roots[0].item.id);
    return expanded;
}

export function getTickStates(
    roots: TreeNode[],
    selectedIds: Set<string>,
    includesChildren: boolean,
): Map<string, TickState> {
    const states = new Map<string, TickState>();
    const visit = (node: TreeNode, isIncluded: boolean): boolean => {
        const isTicked = selectedIds.has(node.item.id);
        const isAnyInsideTicked = node.children
            .map((child) => visit(child, includesChildren && (isIncluded || isTicked)))
            .some(Boolean);
        let state: TickState = 'unticked';
        if (isIncluded) state = 'included';
        else if (isTicked) state = 'ticked';
        else if (isAnyInsideTicked) state = 'partial';
        states.set(node.item.id, state);
        return isTicked || isAnyInsideTicked;
    };
    roots.forEach((root) => visit(root, false));
    return states;
}

/** Ticks or unticks a node. A ticked parent replaces the ticks inside it when it includes them. */
export function toggleNode(selectedIds: Set<string>, node: TreeNode, includesChildren: boolean): Set<string> {
    const next = new Set(selectedIds);
    if (next.delete(node.item.id)) return next;
    const untickInside = (child: TreeNode) => {
        next.delete(child.item.id);
        child.children.forEach(untickInside);
    };
    if (includesChildren) node.children.forEach(untickInside);
    next.add(node.item.id);
    return next;
}
