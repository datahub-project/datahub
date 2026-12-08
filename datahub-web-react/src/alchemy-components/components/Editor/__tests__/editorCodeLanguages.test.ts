import refractor, { RefractorNode } from 'refractor/core';
import { beforeEach, describe, expect, it } from 'vitest';

import {
    listEditorCodeLanguages,
    registerEditorCodeLanguages,
} from '@components/components/Editor/editorCodeLanguages';

function textOf(node: RefractorNode): string {
    return node.type === 'text' ? node.value : node.children.map(textOf).join('');
}

describe('editor code languages', () => {
    // refractor is a module singleton, so register in every test rather than relying on test order.
    beforeEach(() => {
        registerEditorCodeLanguages();
    });

    it('registers the full catalog, including java, scala, and go', () => {
        const languages = listEditorCodeLanguages();

        expect(languages).toEqual(expect.arrayContaining(['java', 'scala', 'go', 'sql', 'python']));
        expect(refractor.registered('java')).toBe(true);
        expect(refractor.registered('scala')).toBe(true);
        expect(refractor.registered('go')).toBe(true);
    });

    it('offers mermaid and highlights it', () => {
        expect(listEditorCodeLanguages()).toContain('mermaid');
        expect(refractor.highlight('graph TD; A-->B', 'mermaid').length).toBeGreaterThan(1);
    });

    it('highlights mermaid keywords only at the start of a statement, and whole arrows', () => {
        const tokens = refractor
            .highlight('sequenceDiagram\n    A->>B: see the end\n    B-->>A: note', 'mermaid')
            .flatMap((node) =>
                node.type === 'element' ? [{ type: String(node.properties.className?.[1]), text: textOf(node) }] : [],
            );

        expect(tokens).toContainEqual({ type: 'keyword', text: 'sequenceDiagram' });
        expect(tokens).toContainEqual({ type: 'operator', text: '->>' });
        expect(tokens).toContainEqual({ type: 'operator', text: '-->>' });
        expect(tokens.filter((token) => token.type === 'keyword')).toHaveLength(1);
    });
});
