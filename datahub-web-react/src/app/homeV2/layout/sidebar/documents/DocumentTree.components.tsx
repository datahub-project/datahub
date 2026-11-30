import { useDroppable } from '@dnd-kit/core';
import React from 'react';
import styled from 'styled-components';

import { useDocumentTree } from '@app/document/DocumentTreeContext';
import { DOCUMENT_ROOT_DROP_ID, canDropDocument } from '@app/document/utils/documentDragDrop.utils';

const DropZone = styled.div<{ $isDropTarget: boolean }>`
    border-radius: 6px;
    ${(props) =>
        props.$isDropTarget &&
        `
        background-color: ${props.theme.colors.bgSelectedSubtle};
        box-shadow: inset 0 0 0 1px ${props.theme.colors.borderBrand};
    `}
`;

type RootDropZoneProps = {
    enabled: boolean;
    children: React.ReactNode;
};

function ActiveRootDropZone({ children }: { children: React.ReactNode }) {
    const { getNode } = useDocumentTree();
    const { setNodeRef, isOver, active } = useDroppable({ id: DOCUMENT_ROOT_DROP_ID });
    const isDropTarget = isOver && !!active && canDropDocument(String(active.id), null, getNode);

    return (
        <DropZone ref={setNodeRef} $isDropTarget={isDropTarget} data-testid="document-tree-root-drop-zone">
            {children}
        </DropZone>
    );
}

/**
 * Wraps the "DataHub" section header so a document dropped on it moves to the top level.
 * The droppable only mounts when enabled: picker trees (e.g. the Move dialog) sit inside the
 * sidebar's DndContext via their portal, and a second registration of the same id would
 * replace the sidebar's and remove it on unmount.
 */
export function RootDropZone({ enabled, children }: RootDropZoneProps) {
    if (!enabled) return <>{children}</>;
    return <ActiveRootDropZone>{children}</ActiveRootDropZone>;
}
