import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React, { useEffect } from 'react';
import { describe, expect, it, vi } from 'vitest';

import { DocumentTreeNode, DocumentTreeProvider, useDocumentTree } from '@app/document/DocumentTreeContext';
import { DocumentTree } from '@app/homeV2/layout/sidebar/documents/DocumentTree';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

vi.mock('@app/document/hooks/useLoadDocumentTree', () => ({
    useLoadDocumentTree: () => ({
        loadChildren: vi.fn().mockResolvedValue([]),
        loadMoreChildren: vi.fn().mockResolvedValue([]),
        loading: false,
        loadingMoreRoots: false,
        hasMoreRoots: false,
        hasMoreChildren: () => false,
        rootObserverRef: { current: null },
    }),
}));

vi.mock('@app/document/hooks/useRevealDocumentInTree', () => ({
    useRevealDocumentInTree: vi.fn(),
}));

const ROOTS: DocumentTreeNode[] = [
    { urn: 'urn:li:document:handbook', title: 'Engineering Handbook', parentUrn: null, hasChildren: true },
    { urn: 'urn:li:document:runbooks', title: 'Runbooks', parentUrn: null, hasChildren: false },
];

function SeedTree() {
    const { initializeTree } = useDocumentTree();
    useEffect(() => initializeTree(ROOTS), [initializeTree]);
    return null;
}

function renderTree(props: Partial<React.ComponentProps<typeof DocumentTree>> = {}) {
    return render(
        <MockedProvider>
            <TestPageContainer>
                <DocumentTreeProvider>
                    <SeedTree />
                    <DocumentTree onCreateChild={vi.fn()} {...props} />
                </DocumentTreeProvider>
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('DocumentTree drag and drop', () => {
    it('makes sidebar rows and the DataHub header drop targets in navigation mode', async () => {
        renderTree();

        expect(await screen.findByTestId('document-tree-drag-urn:li:document:handbook')).toBeInTheDocument();
        expect(screen.getByTestId('document-tree-drag-urn:li:document:runbooks')).toBeInTheDocument();
        expect(screen.getByTestId('document-tree-root-drop-zone')).toBeInTheDocument();
    });

    // Pickers sit inside the sidebar's DndContext through their portal; registering their rows
    // would replace the sidebar's drop targets (same urns) and remove them when the picker closes.
    it.each([
        ['the Move picker', { onSelectDocument: vi.fn(), hideActions: true }],
        ['multi-select', { multiSelect: true, checkedUrns: new Set<string>() }],
        ['a tree with the actions menu hidden', { hideActionsMenu: true }],
    ])('does not register drag and drop in %s', async (_label, props) => {
        renderTree(props);

        expect(await screen.findByTestId('document-tree-item-urn:li:document:handbook')).toBeInTheDocument();
        expect(screen.queryByTestId('document-tree-drag-urn:li:document:handbook')).not.toBeInTheDocument();
        expect(screen.queryByTestId('document-tree-root-drop-zone')).not.toBeInTheDocument();
    });
});
