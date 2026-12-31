import { MockedProvider } from '@apollo/client/testing';
import { useDndContext } from '@dnd-kit/core';
import { render } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import { DocumentTreeProvider } from '@app/document/DocumentTreeContext';
import DocumentTreeDragDropProvider from '@app/homeV2/layout/sidebar/documents/DocumentTreeDragDropProvider';
import { DocumentTreeItem } from '@app/homeV2/layout/sidebar/documents/DocumentTreeItem';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const URN = 'urn:li:document:shared';

let registeredDroppables: string[] = [];

function DroppableProbe() {
    const { droppableContainers } = useDndContext();
    registeredDroppables = droppableContainers.getEnabled().map((container) => String(container.id));
    return null;
}

function Row({ isDraggable }: { isDraggable: boolean }) {
    return (
        <DocumentTreeItem
            urn={URN}
            title="Shared"
            level={0}
            hasChildren={false}
            isExpanded={false}
            isSelected={false}
            onToggleExpand={vi.fn()}
            onClick={vi.fn()}
            onCreateChild={vi.fn()}
            hideActions
            isDraggable={isDraggable}
        />
    );
}

// The Move dialog's picker tree renders the same urns with drag disabled, and sits inside the
// sidebar's DndContext through its portal.
function Tree({ showPicker }: { showPicker: boolean }) {
    return (
        <MockedProvider>
            <TestPageContainer>
                <DocumentTreeProvider>
                    <DocumentTreeDragDropProvider>
                        <Row isDraggable />
                        {showPicker && <Row isDraggable={false} />}
                        <DroppableProbe />
                    </DocumentTreeDragDropProvider>
                </DocumentTreeProvider>
            </TestPageContainer>
        </MockedProvider>
    );
}

describe('DocumentTreeItem drag and drop', () => {
    it('keeps the sidebar row droppable after a non-draggable row with the same urn unmounts', () => {
        const { rerender } = render(<Tree showPicker={false} />);
        expect(registeredDroppables).toContain(URN);

        rerender(<Tree showPicker />);
        rerender(<Tree showPicker={false} />);

        expect(registeredDroppables).toContain(URN);
    });
});
