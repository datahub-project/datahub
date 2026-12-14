import { toast } from '@components';
import { useCallback } from 'react';
import { useTranslation } from 'react-i18next';

import analytics, { DocumentEditType, EventType } from '@app/analytics';
import { DocumentTreeNode, useDocumentTree } from '@app/document/DocumentTreeContext';
import { ErrorCodes } from '@app/sharedV2/constants';

import {
    useCreateDocumentMutation,
    useDeleteDocumentMutation,
    useMoveDocumentMutation,
    useUpdateDocumentContentsMutation,
} from '@graphql/document.generated';
import { DocumentState } from '@types';

/**
 * Hooks that combine tree state updates with backend mutations.
 *
 * Pattern:
 * 1. Optimistically update tree state (instant UI feedback)
 * 2. Call backend mutation
 * 3. Rollback tree state on error
 *
 * This decouples UI state from Apollo cache and avoids eventual consistency issues.
 */

// ==================== 1. CREATE DOCUMENT ====================

export function useCreateDocumentTreeMutation() {
    const { t } = useTranslation('misc');
    const { addNode, deleteNode } = useDocumentTree();
    const [createDocumentMutation] = useCreateDocumentMutation();

    const createDocument = useCallback(
        async (input: { title: string; parentDocument?: string | null; subType?: string }) => {
            // Generate temporary URN for optimistic update
            const tempUrn = `temp:${Date.now()}`;
            const isRoot = !input.parentDocument;
            const rootCreateOptions = isRoot ? ({ placement: 'start' } as const) : undefined;

            // 1. Optimistically add to tree — root creates at top (matches last-modified default)
            const optimisticNode: DocumentTreeNode = {
                urn: tempUrn,
                title: input.title,
                parentUrn: input.parentDocument || null,
                hasChildren: false,
                children: [],
            };
            addNode(optimisticNode, rootCreateOptions);

            try {
                // 2. Call backend mutation
                const result = await createDocumentMutation({
                    variables: {
                        input: {
                            title: input.title,
                            parentDocument: input.parentDocument,
                            subType: input.subType, // No default subType - let users choose
                            state: DocumentState.Published, // UI-created documents are published by default
                            contents: { text: '' }, // Empty initial content
                            settings: { showInGlobalContext: true }, // UI-created documents are always visible in global context
                        },
                    },
                });

                const newUrn = result.data?.createDocument;
                if (!newUrn) {
                    /* untranslated-text -- internal error, not user-visible */
                    throw new Error('Failed to create document');
                }

                // 3. Replace temp node with real node
                deleteNode(tempUrn);
                addNode(
                    {
                        urn: newUrn,
                        title: input.title,
                        parentUrn: input.parentDocument || null,
                        hasChildren: false,
                        children: [],
                    },
                    rootCreateOptions,
                );

                // 4. Track analytics event
                analytics.event({
                    type: EventType.CreateDocumentEvent,
                    documentUrn: newUrn,
                    documentType: input.subType,
                    hasParent: !!input.parentDocument,
                    parentDocumentUrn: input.parentDocument || undefined,
                });

                return newUrn;
            } catch (error) {
                console.error('Failed to create document:', error);
                toast.error(badRequestMessage(error) ?? t('document.createError'));

                // 4. Rollback - remove optimistic node
                deleteNode(tempUrn);

                return null;
            }
        },
        [addNode, deleteNode, createDocumentMutation, t],
    );

    return { createDocument };
}

// ==================== 2. EDIT DOCUMENT TITLE ====================

export function useUpdateDocumentTitleMutation() {
    const { t } = useTranslation('misc');
    const { updateNodeTitle, getNode } = useDocumentTree();
    const [updateContentsMutation] = useUpdateDocumentContentsMutation();

    const updateTitle = useCallback(
        async (urn: string, newTitle: string, documentType?: string) => {
            // Get old title for rollback
            const oldTitle = getNode(urn)?.title;

            // 1. Optimistically update tree state
            updateNodeTitle(urn, newTitle);

            try {
                // 2. Call backend mutation
                const result = await updateContentsMutation({
                    variables: {
                        input: { urn, title: newTitle },
                    },
                });

                if (!result.data?.updateDocumentContents) {
                    /* untranslated-text -- internal error, not user-visible */
                    throw new Error('Failed to update title');
                }

                // Track analytics event
                analytics.event({
                    type: EventType.EditDocumentEvent,
                    documentUrn: urn,
                    editType: DocumentEditType.Title,
                    documentType,
                });

                return true;
            } catch (error) {
                console.error('Failed to update title:', error);
                toast.error(t('document.updateTitleError'));

                // 3. Rollback on error
                if (oldTitle) {
                    updateNodeTitle(urn, oldTitle);
                }

                return false;
            }
        },
        [updateNodeTitle, getNode, updateContentsMutation, t],
    );

    return { updateTitle };
}

// ==================== 3. MOVE DOCUMENT ====================

export function useMoveDocumentTreeMutation() {
    const { t } = useTranslation('misc');
    const { moveNode, getNode, getChildren } = useDocumentTree();
    const [moveDocumentMutation] = useMoveDocumentMutation();

    const moveDocument = useCallback(
        async (urn: string, newParentUrn: string | null) => {
            // Get old parent for rollback
            const node = getNode(urn);
            const oldParentUrn = node?.parentUrn;

            if (oldParentUrn === undefined) {
                console.error('Document not found in tree:', urn);
                return false;
            }
            // Remember where it sat so a failed move puts it back in the same spot, and whether
            // the target already had children so a failed drop doesn't leave it with an expander.
            const originalIndex = getChildren(oldParentUrn).findIndex((sibling) => sibling.urn === urn);
            const targetHadChildren = newParentUrn ? getNode(newParentUrn)?.hasChildren : undefined;

            // 1. Optimistically update tree state
            moveNode(urn, newParentUrn);

            try {
                // 2. Call backend mutation
                const result = await moveDocumentMutation({
                    variables: {
                        input: {
                            urn,
                            parentDocument: newParentUrn,
                        },
                    },
                });

                if (!result.data?.moveDocument) {
                    /* untranslated-text -- internal error, not user-visible */
                    throw new Error('Failed to move document');
                }

                // Track analytics event
                analytics.event({
                    type: EventType.MoveDocumentEvent,
                    documentUrn: urn,
                    oldParentDocumentUrn: oldParentUrn || undefined,
                    newParentDocumentUrn: newParentUrn || undefined,
                });

                toast.success(t('document.moveSuccess'));
                return true;
            } catch (error) {
                console.error('Failed to move document:', error);
                toast.error(badRequestMessage(error) ?? t('document.moveError'));

                // 3. Rollback on error
                moveNode(urn, oldParentUrn, {
                    index: originalIndex >= 0 ? originalIndex : undefined,
                    previousParentHasChildren: targetHadChildren,
                });

                return false;
            }
        },
        [moveNode, getNode, getChildren, moveDocumentMutation, t],
    );

    return { moveDocument };
}

// ==================== 4. DELETE DOCUMENT ====================

export function useDeleteDocumentTreeMutation() {
    const { t } = useTranslation('misc');
    const { deleteNode, getNode, addNode } = useDocumentTree();
    const [deleteDocumentMutation] = useDeleteDocumentMutation();

    const deleteDocument = useCallback(
        async (urn: string) => {
            // Get node for rollback (may be null if document isn't in tree, e.g., opened in modal)
            const node = getNode(urn);

            // 1. Optimistically update tree state (only if node exists in tree)
            if (node) {
                deleteNode(urn);
            }

            try {
                // 2. Call backend mutation (always call, even if not in tree)
                const result = await deleteDocumentMutation({
                    variables: { urn },
                });

                if (!result.data?.deleteDocument) {
                    /* untranslated-text -- internal error, not user-visible */
                    throw new Error('Failed to delete document');
                }

                // Track analytics event
                analytics.event({
                    type: EventType.DeleteDocumentEvent,
                    documentUrn: urn,
                });

                return true;
            } catch (error) {
                console.error('Failed to delete document:', error);
                toast.error(badRequestMessage(error) ?? t('document.deleteError'));

                // 3. Rollback on error (only if node was in tree)
                if (node) {
                    addNode(node);
                }

                return false;
            }
        },
        [deleteNode, getNode, addNode, deleteDocumentMutation, t],
    );

    return { deleteDocument };
}

function badRequestMessage(error: unknown): string | undefined {
    if (typeof error !== 'object' || error === null || !('graphQLErrors' in error)) {
        return undefined;
    }
    const { graphQLErrors } = error as { graphQLErrors?: { message?: string; extensions?: { code?: number } }[] };
    const first = graphQLErrors?.[0];
    if (first?.extensions?.code === ErrorCodes.BadRequest && first.message) {
        return first.message;
    }
    return undefined;
}
