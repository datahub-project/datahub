import { useDraggable, useDroppable } from '@dnd-kit/core';
import React, { useCallback } from 'react';
import styled from 'styled-components';

import { useDocumentTree } from '@app/document/DocumentTreeContext';
import { canDropDocument } from '@app/document/utils/documentDragDrop.utils';

const INTERACTIVE_SELECTOR = 'button, [role="button"], a[href], input, select, textarea';

// Drop highlight uses an inset outline so the row's height and indent don't shift mid-drag.
const DragDropWrap = styled.div<{ $isDragging: boolean; $isDropTarget: boolean }>`
    border-radius: 6px;
    opacity: ${(props) => (props.$isDragging ? 0.4 : 1)};
    ${(props) =>
        props.$isDropTarget &&
        `
        background-color: ${props.theme.colors.bgSelectedSubtle};
        box-shadow: inset 0 0 0 1px ${props.theme.colors.borderBrand};
    `}
`;

type DraggableDocumentRowProps = {
    urn: string;
    children: React.ReactNode;
};

/**
 * Makes a sidebar row draggable and a drop target. Render it only for rows that can actually
 * move: dnd-kit keys draggables and droppables by id, so a second, disabled registration of the
 * same urn (e.g. the Move dialog's picker, which sits in this DndContext through its portal)
 * would replace this row's and remove it on unmount.
 */
export function DraggableDocumentRow({ urn, children }: DraggableDocumentRowProps) {
    const { getNode } = useDocumentTree();
    const { setNodeRef: setDragRef, listeners, isDragging } = useDraggable({ id: urn });
    const { setNodeRef: setDropRef, isOver, active } = useDroppable({ id: urn });

    const setRef = useCallback(
        (element: HTMLDivElement | null) => {
            setDragRef(element);
            setDropRef(element);
        },
        [setDragRef, setDropRef],
    );

    const handlePointerDown = useCallback(
        (event: React.PointerEvent<HTMLDivElement>) => {
            const row = event.currentTarget;
            const target = event.target as Element;
            // React bubbles events from portals (the ⋮ menu's Move dialog, tooltips) through this
            // row, so only start a drag for pointer-downs inside the row's own DOM.
            if (!row.contains(target)) return;
            // Presses on the row's own controls (expand caret, ⋮, +) stay clicks: a drag would
            // start after a few pixels of movement and dnd-kit would swallow the click.
            const control = target.closest(INTERACTIVE_SELECTOR);
            if (control && row.contains(control)) return;
            listeners?.onPointerDown?.(event);
        },
        [listeners],
    );

    const isDropTarget = isOver && !!active && canDropDocument(String(active.id), urn, getNode);

    // Only pointer listeners are attached: dnd-kit's attributes would make this wrapper a
    // role="button" around the row's own buttons. Keyboard users move docs via the ⋮ menu.
    return (
        <DragDropWrap
            ref={setRef}
            $isDragging={isDragging}
            $isDropTarget={isDropTarget}
            data-testid={`document-tree-drag-${urn}`}
            onPointerDown={handlePointerDown}
        >
            {children}
        </DragDropWrap>
    );
}
