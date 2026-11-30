import { DocumentTreeNode } from '@app/document/DocumentTreeContext';
import {
    DOCUMENT_ROOT_DROP_ID,
    canDropDocument,
    dropIdToParentUrn,
    resolveDocumentDrop,
} from '@app/document/utils/documentDragDrop.utils';

// root-a
//   child-a1
//     grandchild-a1x
// root-b
// external (platform-sourced, top level)
const NODES: DocumentTreeNode[] = [
    { urn: 'root-a', title: 'Root A', parentUrn: null, hasChildren: true },
    { urn: 'child-a1', title: 'Child A1', parentUrn: 'root-a', hasChildren: true },
    { urn: 'grandchild-a1x', title: 'Grandchild', parentUrn: 'child-a1', hasChildren: false },
    { urn: 'root-b', title: 'Root B', parentUrn: null, hasChildren: false },
    { urn: 'external', title: 'External', parentUrn: null, hasChildren: false, isExternal: true },
];
const byUrn = new Map(NODES.map((n) => [n.urn, n]));
const getNode = (urn: string) => byUrn.get(urn);

describe('canDropDocument', () => {
    it('allows nesting a document under another document', () => {
        expect(canDropDocument('root-b', 'root-a', getNode)).toBe(true);
        expect(canDropDocument('grandchild-a1x', 'root-b', getNode)).toBe(true);
    });

    it('allows moving a nested document to the top level', () => {
        expect(canDropDocument('child-a1', null, getNode)).toBe(true);
    });

    it('rejects drops that would not change the parent', () => {
        expect(canDropDocument('child-a1', 'root-a', getNode)).toBe(false);
        expect(canDropDocument('root-b', null, getNode)).toBe(false);
    });

    it('rejects dropping a document onto itself or one of its descendants', () => {
        expect(canDropDocument('root-a', 'root-a', getNode)).toBe(false);
        expect(canDropDocument('root-a', 'grandchild-a1x', getNode)).toBe(false);
    });

    it('rejects moving external documents or nesting under them', () => {
        expect(canDropDocument('external', 'root-a', getNode)).toBe(false);
        expect(canDropDocument('root-b', 'external', getNode)).toBe(false);
    });
});

describe('dropIdToParentUrn', () => {
    it('maps the root drop zone to null and document ids to themselves', () => {
        expect(dropIdToParentUrn(DOCUMENT_ROOT_DROP_ID)).toBeNull();
        expect(dropIdToParentUrn('root-a')).toBe('root-a');
    });
});

describe('resolveDocumentDrop', () => {
    it('returns the parent to move under for an allowed drop', () => {
        expect(resolveDocumentDrop('root-b', 'root-a', getNode)).toBe('root-a');
        expect(resolveDocumentDrop('child-a1', DOCUMENT_ROOT_DROP_ID, getNode)).toBeNull();
    });

    it('returns undefined when dropped outside a target or onto a disallowed one', () => {
        expect(resolveDocumentDrop('root-b', undefined, getNode)).toBeUndefined();
        expect(resolveDocumentDrop('root-a', 'grandchild-a1x', getNode)).toBeUndefined();
        expect(resolveDocumentDrop('root-b', DOCUMENT_ROOT_DROP_ID, getNode)).toBeUndefined();
    });
});
