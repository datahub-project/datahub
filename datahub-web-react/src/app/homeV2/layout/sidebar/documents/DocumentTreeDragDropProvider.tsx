import {
    DndContext,
    DragEndEvent,
    DragOverlay,
    DragStartEvent,
    PointerSensor,
    useSensor,
    useSensors,
} from '@dnd-kit/core';
import React, { useCallback, useState } from 'react';
import styled from 'styled-components';

import { useDocumentTree } from '@app/document/DocumentTreeContext';
import { useMoveDocumentTreeMutation } from '@app/document/hooks/useDocumentTreeMutations';
import { resolveDocumentDrop } from '@app/document/utils/documentDragDrop.utils';

// A small movement threshold keeps plain clicks (select / expand) working on draggable rows.
const DRAG_ACTIVATION_DISTANCE_PX = 6;

const DragPreview = styled.div`
    max-width: 240px;
    padding: 4px 8px;
    border-radius: 6px;
    background: ${(props) => props.theme.colors.bgSurface};
    border: 1px solid ${(props) => props.theme.colors.border};
    box-shadow: ${(props) => props.theme.colors.shadowMd};
    color: ${(props) => props.theme.colors.text};
    font-size: 14px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    cursor: grabbing;
`;

type Props = {
    children: React.ReactNode;
};

export default function DocumentTreeDragDropProvider({ children }: Props) {
    const { getNode } = useDocumentTree();
    const { moveDocument } = useMoveDocumentTreeMutation();
    const [activeUrn, setActiveUrn] = useState<string | null>(null);

    const sensors = useSensors(
        useSensor(PointerSensor, { activationConstraint: { distance: DRAG_ACTIVATION_DISTANCE_PX } }),
    );

    const handleDragStart = useCallback((event: DragStartEvent) => {
        setActiveUrn(String(event.active.id));
    }, []);

    const handleDragEnd = useCallback(
        (event: DragEndEvent) => {
            setActiveUrn(null);
            const draggedUrn = String(event.active.id);
            const targetParentUrn = resolveDocumentDrop(
                draggedUrn,
                event.over ? String(event.over.id) : undefined,
                getNode,
            );
            // Optimistic tree update, toast and rollback all live in the shared move mutation.
            if (targetParentUrn !== undefined) moveDocument(draggedUrn, targetParentUrn);
        },
        [getNode, moveDocument],
    );

    const handleDragCancel = useCallback(() => setActiveUrn(null), []);

    const activeTitle = activeUrn ? getNode(activeUrn)?.title : undefined;

    return (
        <DndContext
            sensors={sensors}
            onDragStart={handleDragStart}
            onDragEnd={handleDragEnd}
            onDragCancel={handleDragCancel}
        >
            {children}
            <DragOverlay dropAnimation={null}>
                {activeTitle ? <DragPreview data-testid="document-tree-drag-preview">{activeTitle}</DragPreview> : null}
            </DragOverlay>
        </DndContext>
    );
}
