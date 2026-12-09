import { DocumentTreeNode } from '@app/document/DocumentTreeContext';

/** Droppable id for the top-level ("DataHub" section) drop target. */
export const DOCUMENT_ROOT_DROP_ID = '__document_root__';

type GetNode = (urn: string) => DocumentTreeNode | undefined;

/** True when `urn` is `ancestorUrn` itself or sits anywhere beneath it in the loaded tree. */
function isSelfOrDescendant(urn: string, ancestorUrn: string, getNode: GetNode): boolean {
    const visited = new Set<string>();
    let cursor: string | null = urn;
    while (cursor && !visited.has(cursor)) {
        if (cursor === ancestorUrn) return true;
        visited.add(cursor);
        cursor = getNode(cursor)?.parentUrn ?? null;
    }
    return false;
}

/**
 * Whether dropping `draggedUrn` onto `targetParentUrn` (null = top level) is a real move.
 * Mirrors the Move dialog: only native documents move, only under native documents, and
 * never under itself or one of its own descendants.
 */
export function canDropDocument(draggedUrn: string, targetParentUrn: string | null, getNode: GetNode): boolean {
    const dragged = getNode(draggedUrn);
    if (!dragged || dragged.isExternal) return false;
    if (dragged.parentUrn === targetParentUrn) return false;
    if (targetParentUrn === null) return true;

    const target = getNode(targetParentUrn);
    if (!target || target.isExternal) return false;
    return !isSelfOrDescendant(targetParentUrn, draggedUrn, getNode);
}

/** Maps a dnd-kit droppable id back to the parent urn it represents. */
export function dropIdToParentUrn(dropId: string): string | null {
    return dropId === DOCUMENT_ROOT_DROP_ID ? null : dropId;
}

/**
 * The parent a finished drag should move `draggedId` under, or `undefined` when the drop
 * should do nothing (dropped outside any target, or onto a target that isn't allowed).
 */
export function resolveDocumentDrop(
    draggedId: string,
    overId: string | undefined,
    getNode: GetNode,
): string | null | undefined {
    if (overId === undefined) return undefined;
    const targetParentUrn = dropIdToParentUrn(overId);
    return canDropDocument(draggedId, targetParentUrn, getNode) ? targetParentUrn : undefined;
}
