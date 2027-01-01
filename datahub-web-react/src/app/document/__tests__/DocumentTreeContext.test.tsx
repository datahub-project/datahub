import { act } from '@testing-library/react';
import React from 'react';

import { DocumentTreeNode, DocumentTreeProvider, useDocumentTree } from '@app/document/DocumentTreeContext';
import { renderHook } from '@utils/test-utils/renderHook';

function makeNode(urn: string, parentUrn: string | null = null): DocumentTreeNode {
    return {
        urn,
        title: urn,
        parentUrn,
        hasChildren: false,
    };
}

describe('DocumentTreeContext root replacement', () => {
    const wrapper = ({ children }: { children: React.ReactNode }) => (
        <DocumentTreeProvider>{children}</DocumentTreeProvider>
    );

    it('drops scrolled-in roots on the next first page and keeps an optimistic create', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([makeNode('a'), makeNode('b')]);
            result.current.appendRootNodes([makeNode('c')]);
        });
        act(() => {
            result.current.addNode(makeNode('optimistic'), { placement: 'start' });
        });
        act(() => {
            result.current.initializeTree([makeNode('b'), makeNode('a')]);
        });

        expect(result.current.getRootNodes().map((node) => node.urn)).toEqual(['optimistic', 'b', 'a']);
    });

    it('keeps a document moved to root across a first-page reload', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.addNode(makeNode('parent'));
            result.current.addNode(makeNode('child', 'parent'));
        });
        act(() => {
            result.current.moveNode('child', null);
        });
        act(() => {
            result.current.initializeTree([makeNode('parent')]);
        });

        expect(result.current.getRootNodes().map((node) => node.urn)).toEqual(['child', 'parent']);
    });

    it('leaves an unloaded target unloaded so expanding fetches its existing children', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([{ ...makeNode('target'), hasChildren: true }, makeNode('moved')]);
        });
        act(() => {
            result.current.moveNode('moved', 'target');
        });

        const target = result.current.getNode('target');
        expect(target?.hasChildren).toBe(true);
        expect(target?.children).toBeUndefined();
        expect(result.current.getRootNodes().map((node) => node.urn)).toEqual(['target']);
    });

    // The move mutation rolls back with the moveNode it captured before the optimistic move.
    it('restores a root document to its original position when a move is rolled back', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([makeNode('a'), makeNode('b'), { ...makeNode('folder'), hasChildren: true }]);
        });
        const { moveNode } = result.current;
        act(() => moveNode('b', 'folder'));
        act(() => moveNode('b', null, { index: 1 }));

        expect(result.current.getRootNodes().map((node) => node.urn)).toEqual(['a', 'b', 'folder']);
        expect(result.current.getNode('b')?.parentUrn).toBeNull();
    });

    it('restores a nested document to its original position when a move to root is rolled back', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([{ ...makeNode('folder'), hasChildren: true }]);
            result.current.setNodeChildren('folder', [
                makeNode('c1', 'folder'),
                makeNode('c2', 'folder'),
                makeNode('c3', 'folder'),
            ]);
        });
        const { moveNode } = result.current;
        act(() => moveNode('c2', null));
        act(() => moveNode('c2', 'folder', { index: 1 }));

        expect(result.current.getRootNodes().map((node) => node.urn)).toEqual(['folder']);
        expect(result.current.getNode('folder')?.children?.map((node) => node.urn)).toEqual(['c1', 'c2', 'c3']);
    });

    it('keeps a moved document when the target first loads a page that predates the move', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([{ ...makeNode('target'), hasChildren: true }, makeNode('moved')]);
        });
        act(() => result.current.moveNode('moved', 'target'));
        // Search index hasn't caught up: the first children page omits the moved document.
        act(() => result.current.setNodeChildren('target', [makeNode('existing', 'target')]));

        expect(result.current.getNode('target')?.children?.map((node) => node.urn)).toEqual(['moved', 'existing']);
    });

    it('keeps the local root pin when moving a pinned document is rolled back', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([{ ...makeNode('folder'), hasChildren: true }]);
            result.current.addNode(makeNode('created'), { placement: 'start' });
        });
        const { moveNode } = result.current;
        act(() => moveNode('created', 'folder'));
        act(() => moveNode('created', null, { index: 0 }));
        // Page-0 reload before search has indexed the new document.
        act(() => result.current.initializeTree([{ ...makeNode('folder'), hasChildren: true }]));

        expect(result.current.getRootNodes().map((node) => node.urn)).toEqual(['created', 'folder']);
    });

    it('keeps a local root pin when a platform prefetch appends that urn', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.addNode(makeNode('created'), { placement: 'start' });
            result.current.appendRootNodes([makeNode('created'), makeNode('other-platform-root')], {
                preserveLocalPlacement: true,
            });
        });
        act(() => {
            result.current.initializeTree([makeNode('page0')]);
        });

        expect(result.current.getRootNodes().map((node) => node.urn)).toEqual(['created', 'page0']);
    });

    it('drops a local root pin once a global scroll page includes it', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([makeNode('page0')]);
            result.current.addNode(makeNode('created'), { placement: 'start' });
        });
        act(() => {
            result.current.appendRootNodes([makeNode('created')]);
        });
        act(() => {
            result.current.initializeTree([makeNode('page0')]);
        });

        expect(result.current.getRootNodes().map((node) => node.urn)).toEqual(['page0']);
    });

    it('keeps loaded children when a later page appends the same root', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([makeNode('root')]);
            result.current.setNodeChildren('root', [makeNode('child', 'root')]);
        });
        act(() => {
            result.current.appendRootNodes([{ ...makeNode('root'), hasChildren: true, children: undefined }]);
        });

        expect(result.current.getNode('root')?.children?.map((child) => child.urn)).toEqual(['child']);
    });

    it('drops a created root when a View reload clears the tree', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([makeNode('server')]);
            result.current.addNode(makeNode('created'), { placement: 'start' });
            result.current.setNodeChildren('created', [makeNode('created-child', 'created')]);
        });
        act(() => {
            result.current.initializeTree([]);
        });

        expect(result.current.getRootNodes()).toEqual([]);
        expect(result.current.getNode('created')).toBeUndefined();

        act(() => {
            result.current.initializeTree([makeNode('next-page')]);
        });

        expect(result.current.getRootNodes().map((node) => node.urn)).toEqual(['next-page']);
    });
});

describe('DocumentTreeContext addNode ifMissing', () => {
    const wrapper = ({ children }: { children: React.ReactNode }) => (
        <DocumentTreeProvider>{children}</DocumentTreeProvider>
    );

    // Deep-link reveal: a loaded page of children is batched but not rendered when the reveal
    // stub for the same document is added, so a render-time lookup misses it.
    it('does not duplicate a child whose load is still pending', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([{ ...makeNode('parent'), hasChildren: true }]);
        });
        act(() => {
            result.current.setNodeChildren('parent', [{ ...makeNode('doc', 'parent'), title: 'Server title' }]);
            result.current.addNode({ ...makeNode('doc', 'parent'), title: 'Stub' }, { ifMissing: true });
        });

        expect(result.current.getChildren('parent').map((node) => node.urn)).toEqual(['doc']);
        expect(result.current.getNode('doc')?.title).toBe('Server title');
    });

    it('adds the node when it is not in the tree', () => {
        const { result } = renderHook(() => useDocumentTree(), { wrapper });

        act(() => {
            result.current.initializeTree([{ ...makeNode('parent'), hasChildren: true }]);
        });
        act(() => {
            result.current.addNode(makeNode('doc', 'parent'), { ifMissing: true });
        });

        expect(result.current.getChildren('parent').map((node) => node.urn)).toEqual(['doc']);
    });
});
