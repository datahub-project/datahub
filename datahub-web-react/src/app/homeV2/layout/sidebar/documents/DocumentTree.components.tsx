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

/** Wraps the "DataHub" section header so a document dropped on it moves to the top level. */
export function RootDropZone({ enabled, children }: RootDropZoneProps) {
    const { getNode } = useDocumentTree();
    const { setNodeRef, isOver, active } = useDroppable({ id: DOCUMENT_ROOT_DROP_ID, disabled: !enabled });
    const isDropTarget = enabled && isOver && !!active && canDropDocument(String(active.id), null, getNode);

    if (!enabled) return <>{children}</>;

    return (
        <DropZone ref={setNodeRef} $isDropTarget={isDropTarget} data-testid="document-tree-root-drop-zone">
            {children}
        </DropZone>
    );
}
