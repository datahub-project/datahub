import { MockedProvider } from '@apollo/client/testing';
import { act, fireEvent, render, screen } from '@testing-library/react';
import React, { useEffect } from 'react';
import { createPortal } from 'react-dom';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import { DocumentTreeNode, DocumentTreeProvider, useDocumentTree } from '@app/document/DocumentTreeContext';
import DocumentTreeDragDropProvider from '@app/homeV2/layout/sidebar/documents/DocumentTreeDragDropProvider';
import { DraggableDocumentRow } from '@app/homeV2/layout/sidebar/documents/DocumentTreeItem.components';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const moveDocument = vi.fn().mockResolvedValue(true);
vi.mock('@app/document/hooks/useDocumentTreeMutations', () => ({
    useMoveDocumentTreeMutation: () => ({ moveDocument }),
}));

const A = 'urn:li:document:a';
const B = 'urn:li:document:b';
const ROOTS: DocumentTreeNode[] = [
    { urn: A, title: 'Alpha', parentUrn: null, hasChildren: false },
    { urn: B, title: 'Beta', parentUrn: null, hasChildren: false },
];

// jsdom has no layout: give each row a fixed box so dnd-kit can resolve what is under the pointer.
const ROW_TOP: Record<string, number> = { [`document-tree-drag-${A}`]: 0, [`document-tree-drag-${B}`]: 40 };
const PREVIEW_TESTID = 'document-tree-drag-preview';
const originalRect = Element.prototype.getBoundingClientRect;
// dnd-kit hit-tests with the drag preview's box, which a browser keeps under the pointer.
let pointerY = 0;
const originalPointerEvent = window.PointerEvent;

// jsdom has no PointerEvent, so fireEvent would drop the coordinates and isPrimary dnd-kit reads.
class TestPointerEvent extends MouseEvent {
    isPrimary: boolean;

    pointerId: number;

    constructor(type: string, init: PointerEventInit = {}) {
        super(type, init);
        this.isPrimary = init.isPrimary ?? true;
        this.pointerId = init.pointerId ?? 1;
    }
}

function SeedTree() {
    const { initializeTree } = useDocumentTree();
    useEffect(() => initializeTree(ROOTS), [initializeTree]);
    return null;
}

function renderRows(rowAChildren: React.ReactNode = 'Alpha') {
    return render(
        <MockedProvider>
            <TestPageContainer>
                <DocumentTreeProvider>
                    <SeedTree />
                    <DocumentTreeDragDropProvider>
                        <DraggableDocumentRow urn={A}>{rowAChildren}</DraggableDocumentRow>
                        <DraggableDocumentRow urn={B}>Beta</DraggableDocumentRow>
                    </DocumentTreeDragDropProvider>
                </DocumentTreeProvider>
            </TestPageContainer>
        </MockedProvider>,
    );
}

const flush = () =>
    new Promise<void>((resolve) => {
        setTimeout(resolve, 0);
    });

// dnd-kit measures drop targets in effects after the drag starts, so let those run between moves.
async function moveTo(clientY: number) {
    pointerY = clientY;
    await act(async () => {
        fireEvent.pointerMove(document, { clientX: 20, clientY });
        await flush();
    });
}

async function dragFrom(element: Element, toY: number) {
    pointerY = 15;
    fireEvent.pointerDown(element, { isPrimary: true, button: 0, clientX: 20, clientY: 15 });
    await moveTo(30);
    await moveTo(toY - 5);
    await moveTo(toY);
    await act(async () => {
        fireEvent.pointerUp(document, { clientX: 20, clientY: toY });
        await flush();
    });
}

describe('DocumentTreeDragDropProvider', () => {
    beforeAll(() => {
        window.PointerEvent = TestPointerEvent as unknown as typeof PointerEvent;
    });

    afterAll(() => {
        window.PointerEvent = originalPointerEvent;
    });

    beforeEach(() => {
        moveDocument.mockClear();
        Element.prototype.getBoundingClientRect = function getRect(this: Element) {
            const testId = this.getAttribute('data-testid') ?? '';
            const isPreview =
                testId === PREVIEW_TESTID || this.firstElementChild?.getAttribute('data-testid') === PREVIEW_TESTID;
            const top = isPreview ? pointerY - 15 : ROW_TOP[testId];
            if (top === undefined) return originalRect.call(this);
            return {
                x: 0,
                y: top,
                top,
                left: 0,
                right: 200,
                bottom: top + 30,
                width: 200,
                height: 30,
                toJSON: () => ({}),
            };
        };
    });

    afterEach(() => {
        Element.prototype.getBoundingClientRect = originalRect;
    });

    it('moves the dragged document under the row it is dropped on', async () => {
        renderRows();
        await screen.findByTestId(`document-tree-drag-${A}`);

        await dragFrom(screen.getByTestId(`document-tree-drag-${A}`), 55);

        expect(moveDocument).toHaveBeenCalledWith(A, B);
    });

    it('ignores a press that starts inside a portal the row renders', async () => {
        renderRows(
            <>
                Alpha
                {createPortal(<div>Inside dialog</div>, document.body)}
            </>,
        );
        await screen.findByTestId(`document-tree-drag-${A}`);

        await dragFrom(screen.getByText('Inside dialog'), 55);

        expect(moveDocument).not.toHaveBeenCalled();
    });

    it("ignores a press on the row's own buttons so they stay clickable", async () => {
        renderRows(
            <>
                Alpha
                <button type="button">More actions</button>
            </>,
        );
        await screen.findByTestId(`document-tree-drag-${A}`);

        await dragFrom(screen.getByText('More actions'), 55);

        expect(moveDocument).not.toHaveBeenCalled();
    });
});
