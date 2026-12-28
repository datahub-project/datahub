import React, { useCallback, useContext, useMemo, useRef, useState } from 'react';

import { mergeServerChildNode } from '@app/document/utils/documentTreeNodeMerge';
import { LocalRootPlacement, mergeInitializedRootUrns } from '@app/document/utils/documentTreeRoots';

import { DataPlatform, EntityType } from '@types';

/**
 * Lightweight, fully-resolved representation of a document's creator (the actor
 * on `info.created.actor`). We carry a pre-resolved `displayName` so consumers
 * — namely the sidebar Author filter — can render owner pills without threading
 * an entity registry through the tree.
 *
 * `urn` is also the filter key: the sidebar's Author multi-select stores
 * creator URNs directly.
 */
export interface DocumentCreator {
    urn: string;
    type: EntityType;
    displayName: string;
    pictureLink?: string | null;
}

/**
 * DocumentTreeContext - Single source of truth for the document tree state.
 *
 * This context manages a clean, in-memory tree structure that is completely
 * decoupled from Apollo cache. All tree operations (move, rename, delete)
 * update this state immediately, providing instant UI feedback.
 *
 * Backend mutations happen as side effects, with rollback on failure.
 * No more Apollo cache complexity or eventual consistency issues.
 */

export interface DocumentTreeNode {
    urn: string;
    title: string;
    parentUrn: string | null; // null = root
    hasChildren: boolean;
    /** Best-effort child count for the collapsed-row Pill. May undercount if the
     * discovery query is capped; prefer `children.length` once children are loaded. */
    childCount?: number;
    children?: DocumentTreeNode[]; // Loaded children (undefined = not loaded yet, or merged with server)
    isUnpublished?: boolean; // Any non-PUBLISHED lifecycle stage (or legacy state=UNPUBLISHED) — renders as a dashed icon
    isExternal?: boolean; // info.source.sourceType === EXTERNAL — renders the platform logo instead of folder/file
    platform?: DataPlatform | null; // Source platform; consumed by DocumentSourceLogo when isExternal is true
    creator?: DocumentCreator | null; // Resolved actor on info.created.actor — drives the sidebar's Author multi-select
    /** info.lastModified.time — available on the node for UI; ordering uses searchDocuments sortInput */
    lastModifiedAt?: number;
}

export type AddNodeOptions = {
    /**
     * Root placement. `start` = optimistic create (show at top under last-modified default).
     * `end` = deep-link reveal stub (must not jump above the sorted window).
     */
    placement?: 'start' | 'end';
    /**
     * Skip if the node is already in the tree. Checked against the latest state, so a child
     * whose load is batched but not yet rendered still counts (React 18+ batches after await).
     */
    ifMissing?: boolean;
};

export type MoveNodeOptions = {
    /**
     * Position among the destination's siblings. Rollbacks pass the original index so a failed
     * move puts the document back where it was. Omitted = insert at the top.
     */
    index?: number;
    /**
     * Rollbacks only: the `hasChildren` the node's current parent had before the failed move.
     * Used when that parent's children were never loaded, so the move can't be undone by
     * filtering its child list.
     */
    previousParentHasChildren?: boolean;
};

function insertAt<T>(list: T[], item: T, index: number | undefined): T[] {
    const at = index === undefined ? 0 : Math.max(0, Math.min(index, list.length));
    return [...list.slice(0, at), item, ...list.slice(at)];
}

export type AppendRootNodesOptions = {
    /**
     * Missing-platform prefetch can return a root the user just created or moved.
     * Keep that local pin so the next page-0 reload does not drop it when a
     * different root already represents the platform. Global scroll pages omit
     * this and clear the pin once search has caught up.
     */
    preserveLocalPlacement?: boolean;
};

interface DocumentTreeContextType {
    // Tree state
    nodes: Map<string, DocumentTreeNode>;
    rootUrns: string[];

    // Tree queries
    getNode: (urn: string) => DocumentTreeNode | undefined;
    getRootNodes: () => DocumentTreeNode[];
    /** Roots still pinned locally after the latest page-0 merge. */
    getLocalRootNodes: () => DocumentTreeNode[];
    getChildren: (parentUrn: string | null) => DocumentTreeNode[];

    // Tree mutations (immediate state updates)
    updateNodeTitle: (urn: string, newTitle: string) => void;
    moveNode: (urn: string, newParentUrn: string | null, options?: MoveNodeOptions) => void;
    deleteNode: (urn: string) => void;
    addNode: (node: DocumentTreeNode, options?: AddNodeOptions) => void;
    setNodeChildren: (parentUrn: string | null, children: DocumentTreeNode[]) => void;
    appendRootNodes: (nodes: DocumentTreeNode[], options?: AppendRootNodesOptions) => void;
    appendNodeChildren: (parentUrn: string, nodes: DocumentTreeNode[]) => void;

    // Batch initialization (for loading root documents or initial data)
    initializeTree: (rootNodes: DocumentTreeNode[]) => void;

    // Expansion state (persists across component remounts)
    expandedUrns: Set<string>;
    setExpandedUrns: React.Dispatch<React.SetStateAction<Set<string>>>;
    toggleExpanded: (urn: string) => void;
    expandNode: (urn: string) => void;
    collapseNode: (urn: string) => void;
}

export const DocumentTreeContext = React.createContext<DocumentTreeContextType | undefined>(undefined);

export const useDocumentTree = () => {
    const context = useContext(DocumentTreeContext);
    if (!context) {
        /* untranslated-text -- developer-facing error for hook misuse, not user-visible */
        throw new Error('useDocumentTree must be used within DocumentTreeProvider');
    }
    return context;
};

export const DocumentTreeProvider: React.FC<{ children: React.ReactNode }> = ({ children }) => {
    const [nodes, setNodes] = useState<Map<string, DocumentTreeNode>>(new Map());
    const [rootUrns, setRootUrns] = useState<string[]>([]);
    const [expandedUrns, setExpandedUrns] = useState<Set<string>>(new Set());
    // Roots added in the client (create, move-to-root, reveal stub). Page-0 reloads
    // keep these and drop previously paged server roots from the prior sort.
    const localRootPlacementsRef = useRef<Map<string, LocalRootPlacement>>(new Map());
    // Pins of roots that were optimistically moved away, kept so a failed move can restore them.
    const suspendedRootPlacementsRef = useRef<Map<string, LocalRootPlacement>>(new Map());

    // Query: Get a single node
    const getNode = useCallback(
        (urn: string) => {
            return nodes.get(urn);
        },
        [nodes],
    );

    // Query: Get all root nodes
    const getRootNodes = useCallback(() => {
        return rootUrns.map((urn) => nodes.get(urn)).filter(Boolean) as DocumentTreeNode[];
    }, [nodes, rootUrns]);

    const getLocalRootNodes = useCallback(() => {
        const localNodes: DocumentTreeNode[] = [];
        localRootPlacementsRef.current.forEach((_placement, urn) => {
            const node = nodes.get(urn);
            if (node) localNodes.push(node);
        });
        return localNodes;
    }, [nodes]);

    // Query: Get children of a parent (or root if parentUrn is null)
    const getChildren = useCallback(
        (parentUrn: string | null) => {
            if (parentUrn === null) {
                return getRootNodes();
            }
            const parent = nodes.get(parentUrn);
            return parent?.children || [];
        },
        [nodes, getRootNodes],
    );

    // Mutation: Update node title
    const updateNodeTitle = useCallback((urn: string, newTitle: string) => {
        setNodes((prev) => {
            const updated = new Map(prev);
            const node = updated.get(urn);
            if (node) {
                updated.set(urn, { ...node, title: newTitle });
            }
            return updated;
        });
    }, []);

    // Mutation: Move node to a new parent
    const moveNode = useCallback((urn: string, newParentUrn: string | null, options?: MoveNodeOptions) => {
        const index = options?.index;
        setNodes((prev) => {
            const updated = new Map(prev);
            const node = updated.get(urn);
            if (!node) return prev;

            const oldParentUrn = node.parentUrn;

            // Update the node's parent
            updated.set(urn, { ...node, parentUrn: newParentUrn });

            // Update old parent's children (if loaded)
            if (oldParentUrn !== null) {
                const oldParent = updated.get(oldParentUrn);
                if (oldParent?.children) {
                    updated.set(oldParentUrn, {
                        ...oldParent,
                        children: oldParent.children.filter((c) => c.urn !== urn),
                        hasChildren: oldParent.children.filter((c) => c.urn !== urn).length > 0,
                    });
                } else if (oldParent && options?.previousParentHasChildren !== undefined) {
                    updated.set(oldParentUrn, { ...oldParent, hasChildren: options.previousParentHasChildren });
                }
            }

            // Update new parent's children (if loaded)
            if (newParentUrn !== null) {
                const newParent = updated.get(newParentUrn);
                if (newParent?.children) {
                    updated.set(newParentUrn, {
                        ...newParent,
                        children: insertAt(newParent.children, { ...node, parentUrn: newParentUrn }, index),
                        hasChildren: true,
                    });
                } else if (newParent) {
                    // Children not loaded yet: leave them unloaded so expanding fetches the full list.
                    // Seeding [node] here would hide the parent's existing children on expand.
                    updated.set(newParentUrn, { ...newParent, hasChildren: true });
                }
            }

            return updated;
        });

        // Read root membership from rootUrns itself, not the render-time `nodes`: the move
        // mutation rolls back with the moveNode it captured before the optimistic move, so
        // `nodes` would still show the original parent and the rollback would be a no-op.
        setRootUrns((prev) => {
            const wasRoot = prev.includes(urn);
            const isNowRoot = newParentUrn === null;

            if (wasRoot && !isNowRoot) {
                const placement = localRootPlacementsRef.current.get(urn);
                if (placement) suspendedRootPlacementsRef.current.set(urn, placement);
                localRootPlacementsRef.current.delete(urn);
                return prev.filter((u) => u !== urn);
            }
            if (!wasRoot && isNowRoot) {
                // A real move to root is pinned to the top. A rollback (index given) restores the
                // pin the document had before it left root, if any.
                const suspended = suspendedRootPlacementsRef.current.get(urn);
                suspendedRootPlacementsRef.current.delete(urn);
                const placement = index === undefined ? 'start' : suspended;
                if (placement) localRootPlacementsRef.current.set(urn, placement);
                return insertAt(prev, urn, index);
            }
            return prev;
        });
    }, []);

    // Mutation: Delete node
    const deleteNode = useCallback((urn: string) => {
        setNodes((prev) => {
            const updated = new Map(prev);
            const node = updated.get(urn);
            if (!node) return prev;

            // Remove from parent's children
            if (node.parentUrn !== null) {
                const parent = updated.get(node.parentUrn);
                if (parent?.children) {
                    const newChildren = parent.children.filter((c) => c.urn !== urn);
                    updated.set(node.parentUrn, {
                        ...parent,
                        children: newChildren,
                        hasChildren: newChildren.length > 0,
                    });
                }
            }

            // Remove the node itself
            updated.delete(urn);
            return updated;
        });

        localRootPlacementsRef.current.delete(urn);
        // Update rootUrns if it was a root node
        setRootUrns((prev) => prev.filter((u) => u !== urn));
    }, []);

    // Mutation: Add a new node
    const addNode = useCallback((node: DocumentTreeNode, options?: AddNodeOptions) => {
        const placement = options?.placement ?? 'end';
        const ifMissing = options?.ifMissing ?? false;

        setNodes((prev) => {
            if (ifMissing && prev.has(node.urn)) return prev;
            const updated = new Map(prev);
            updated.set(node.urn, node);

            // Update parent's children and hasChildren flag
            if (node.parentUrn !== null) {
                const parent = updated.get(node.parentUrn);
                if (parent) {
                    if (parent.children) {
                        // Parent has children loaded - add to existing array
                        updated.set(node.parentUrn, {
                            ...parent,
                            children: [node, ...parent.children], // Add at top
                            hasChildren: true,
                        });
                    } else {
                        // Parent exists but children not loaded - initialize children array with this node
                        updated.set(node.parentUrn, {
                            ...parent,
                            children: [node],
                            hasChildren: true,
                        });
                    }
                }
            }

            return updated;
        });

        // Roots: create uses `start` (newest first with last-modified default).
        // Deep-link reveal stubs use `end` so they do not jump the sorted window.
        if (node.parentUrn === null) {
            localRootPlacementsRef.current.set(node.urn, placement);
            setRootUrns((prev) => {
                if (ifMissing && prev.includes(node.urn)) return prev;
                const without = prev.filter((u) => u !== node.urn);
                return placement === 'start' ? [node.urn, ...without] : [...without, node.urn];
            });
        }
    }, []);

    // Merge server pages with local state so optimistic nodes and nested loads survive refetch.
    const setNodeChildren = useCallback((parentUrn: string | null, childNodes: DocumentTreeNode[]) => {
        if (parentUrn === null) {
            setRootUrns((prevRootUrns) => {
                const mergedMap = new Map<string, string>();

                childNodes.forEach((child) => {
                    mergedMap.set(child.urn, child.urn);
                });

                prevRootUrns.forEach((urn) => {
                    if (!mergedMap.has(urn)) {
                        mergedMap.set(urn, urn);
                    }
                });

                return Array.from(mergedMap.values());
            });

            setNodes((prev) => {
                const updated = new Map(prev);
                childNodes.forEach((child) => {
                    updated.set(child.urn, mergeServerChildNode(updated.get(child.urn), child));
                });
                return updated;
            });
        } else {
            setNodes((prev) => {
                const updated = new Map(prev);
                const parent = updated.get(parentUrn);
                if (parent) {
                    const existingChildren = parent.children || [];
                    const mergedMap = new Map<string, DocumentTreeNode>();

                    childNodes.forEach((serverChild) => {
                        mergedMap.set(serverChild.urn, mergeServerChildNode(updated.get(serverChild.urn), serverChild));
                    });

                    existingChildren.forEach((existingChild) => {
                        if (!mergedMap.has(existingChild.urn)) {
                            mergedMap.set(existingChild.urn, existingChild);
                        }
                    });

                    // Documents moved here locally (into this parent while its children were
                    // unloaded) may be missing from a page fetched before search caught up.
                    const movedHere: DocumentTreeNode[] = [];
                    updated.forEach((node) => {
                        if (node.parentUrn === parentUrn && !mergedMap.has(node.urn)) movedHere.push(node);
                    });

                    const mergedChildren = [...movedHere, ...Array.from(mergedMap.values())];

                    updated.set(parentUrn, {
                        ...parent,
                        children: mergedChildren,
                        hasChildren: mergedChildren.length > 0 || parent.hasChildren,
                    });

                    mergedChildren.forEach((child) => updated.set(child.urn, child));
                }
                return updated;
            });
        }
    }, []);

    // Append additional root nodes (used by infinite-scroll pagination of the root list).
    // Dedupes against current rootUrns to avoid double-rendering when a refetch overlaps.
    // Global scroll pages clear local pins; platform-section prefetch must not.
    const appendRootNodes = useCallback((newNodes: DocumentTreeNode[], options?: AppendRootNodesOptions) => {
        if (!options?.preserveLocalPlacement) {
            newNodes.forEach((node) => localRootPlacementsRef.current.delete(node.urn));
        }
        setRootUrns((prev) => {
            const existingSet = new Set(prev);
            const newUrns = newNodes.filter((n) => !existingSet.has(n.urn)).map((n) => n.urn);
            return [...prev, ...newUrns];
        });
        setNodes((prev) => {
            const updated = new Map(prev);
            newNodes.forEach((n) => updated.set(n.urn, mergeServerChildNode(updated.get(n.urn), n)));
            return updated;
        });
    }, []);

    // Append additional children to a parent (used by infinite-scroll pagination of expanded
    // sub-trees). Dedupes by URN so subsequent pages can't introduce duplicates.
    const appendNodeChildren = useCallback((parentUrn: string, newChildren: DocumentTreeNode[]) => {
        setNodes((prev) => {
            const updated = new Map(prev);
            const parent = updated.get(parentUrn);
            if (parent) {
                const existing = parent.children || [];
                const existingSet = new Set(existing.map((c) => c.urn));
                const deduped = newChildren.filter((c) => !existingSet.has(c.urn));
                updated.set(parentUrn, {
                    ...parent,
                    children: [...existing, ...deduped],
                    hasChildren: true,
                });
            }
            newChildren.forEach((c) => updated.set(c.urn, c));
            return updated;
        });
    }, []);

    // Page 0 replaces the root list. Locally added roots stay; roots that only
    // existed because an earlier page was scrolled in do not.
    const initializeTree = useCallback((rootNodes: DocumentTreeNode[]) => {
        if (rootNodes.length === 0) {
            // View changes start from an empty window. A pinned create or move-to-root
            // must not survive into a View that filters it out, including an empty View.
            localRootPlacementsRef.current.clear();
            suspendedRootPlacementsRef.current.clear();
            setRootUrns([]);
            setNodes(new Map());
        } else {
            const serverUrns = rootNodes.map((node) => node.urn);
            serverUrns.forEach((urn) => localRootPlacementsRef.current.delete(urn));
            const localRoots = new Map(localRootPlacementsRef.current);
            setRootUrns((prev) => mergeInitializedRootUrns(prev, serverUrns, localRoots));
            setNodes((prev) => {
                const updated = new Map(prev);
                rootNodes.forEach((serverNode) => {
                    updated.set(serverNode.urn, mergeServerChildNode(updated.get(serverNode.urn), serverNode));
                });
                return updated;
            });
        }
    }, []);

    // Expansion state helpers
    const toggleExpanded = useCallback((urn: string) => {
        setExpandedUrns((prev) => {
            const next = new Set(prev);
            if (next.has(urn)) {
                next.delete(urn);
            } else {
                next.add(urn);
            }
            return next;
        });
    }, []);

    const expandNode = useCallback((urn: string) => {
        setExpandedUrns((prev) => new Set(prev).add(urn));
    }, []);

    const collapseNode = useCallback((urn: string) => {
        setExpandedUrns((prev) => {
            const next = new Set(prev);
            next.delete(urn);
            return next;
        });
    }, []);

    const value = useMemo(
        () => ({
            nodes,
            rootUrns,
            getNode,
            getRootNodes,
            getLocalRootNodes,
            getChildren,
            updateNodeTitle,
            moveNode,
            deleteNode,
            addNode,
            setNodeChildren,
            appendRootNodes,
            appendNodeChildren,
            initializeTree,
            expandedUrns,
            setExpandedUrns,
            toggleExpanded,
            expandNode,
            collapseNode,
        }),
        [
            nodes,
            rootUrns,
            getNode,
            getRootNodes,
            getLocalRootNodes,
            getChildren,
            updateNodeTitle,
            moveNode,
            deleteNode,
            addNode,
            setNodeChildren,
            appendRootNodes,
            appendNodeChildren,
            initializeTree,
            expandedUrns,
            toggleExpanded,
            expandNode,
            collapseNode,
        ],
    );

    return <DocumentTreeContext.Provider value={value}>{children}</DocumentTreeContext.Provider>;
};
