import { createReactManager } from '@remirror/react';
import { waitFor } from '@testing-library/react';
import DOMPurify from 'dompurify';
import { EditorView } from 'prosemirror-view';
import { CodeBlockExtension, MarkdownExtension } from 'remirror/extensions';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { registerEditorCodeLanguages } from '@components/components/Editor/editorCodeLanguages';
import { htmlToMarkdown } from '@components/components/Editor/extensions/htmlToMarkdown';
import { markdownToHtml } from '@components/components/Editor/extensions/markdownToHtml';
import { MermaidPreviewExtension } from '@components/components/Editor/extensions/mermaid/MermaidPreviewExtension';
import {
    MERMAID_PREVIEW_CLASS,
    MERMAID_PREVIEW_STALE_CLASS,
} from '@components/components/Editor/extensions/mermaid/constants';
import { MERMAID_PREVIEW_DELAY_MS } from '@components/components/Editor/extensions/mermaid/mermaidPreviews';

const { initializeMock, parseMock, renderMock } = vi.hoisted(() => ({
    initializeMock: vi.fn(),
    parseMock: vi.fn(),
    renderMock: vi.fn(),
}));
vi.mock('mermaid', () => ({
    default: { initialize: initializeMock, parse: parseMock, render: renderMock },
}));

const MARKDOWN = ['Flow:', '', '```mermaid', 'graph TD; Orders-->Revenue', '```', '', '```sql', 'select 1', '```'].join(
    '\n',
);

let view: EditorView | undefined;

function createEditor(markdown = MARKDOWN) {
    registerEditorCodeLanguages();
    const manager = createReactManager([
        new CodeBlockExtension({}),
        new MarkdownExtension({ htmlSanitizer: DOMPurify.sanitize, htmlToMarkdown, markdownToHtml }),
        new MermaidPreviewExtension({}),
    ]);
    const mount = document.createElement('div');
    document.body.appendChild(mount);
    const editorView = new EditorView(mount, {
        state: manager.createState({ content: markdown, stringHandler: 'markdown' }),
        dispatchTransaction(tr) {
            editorView.updateState(editorView.state.apply(tr));
        },
    });
    manager.addView(editorView);
    view = editorView;
    return { manager, editorView };
}

function previews(): HTMLElement[] {
    return Array.from(document.querySelectorAll<HTMLElement>(`.${MERMAID_PREVIEW_CLASS}`));
}

function firstMermaidBlock(editorView: EditorView): { start: number; end: number } {
    let block: { start: number; end: number } | undefined;
    editorView.state.doc.descendants((node, pos) => {
        if (!block && node.type.name === 'codeBlock' && node.attrs.language === 'mermaid') {
            block = { start: pos, end: pos + node.nodeSize };
        }
        return !block;
    });
    if (!block) throw new Error('no mermaid block');
    return block;
}

function replaceMermaidSource(editorView: EditorView, source: string) {
    let range: { from: number; to: number } | undefined;
    editorView.state.doc.descendants((node, pos) => {
        if (node.type.name === 'codeBlock' && node.attrs.language === 'mermaid') {
            range = { from: pos + 1, to: pos + node.nodeSize - 1 };
        }
        return !range;
    });
    if (!range) throw new Error('no mermaid block');
    editorView.dispatch(editorView.state.tr.insertText(source, range.from, range.to));
}

beforeEach(() => {
    initializeMock.mockReset();
    parseMock.mockReset();
    renderMock.mockReset();
    parseMock.mockImplementation((source: string) =>
        source.includes('-->') ? Promise.resolve(true) : Promise.reject(new Error('invalid')),
    );
    renderMock.mockImplementation((_id: string, source: string) =>
        Promise.resolve({ svg: `<svg><text>${source.includes('Revenue') ? 'v1' : 'v2'}</text></svg>` }),
    );
});

afterEach(() => {
    view?.destroy();
    view?.dom.parentElement?.remove();
    view = undefined;
});

describe('MermaidPreviewExtension', () => {
    it('draws a diagram under each mermaid code block only', async () => {
        createEditor();

        await waitFor(() => expect(previews()[0]?.querySelector('svg')).toBeTruthy());
        expect(previews()).toHaveLength(1);
        expect(previews()[0].previousElementSibling?.tagName).toBe('PRE');
        expect(previews()[0].previousElementSibling?.textContent).toContain('Orders-->Revenue');
    });

    it('keeps the preview out of the saved markdown', async () => {
        const { manager, editorView } = createEditor();
        await waitFor(() => expect(previews()[0]?.querySelector('svg')).toBeTruthy());

        const markdown = manager.store.helpers.getMarkdown(editorView.state);

        expect(markdown).toContain('```mermaid');
        expect(markdown).not.toContain('<svg');
        expect(markdown).not.toContain('v1');
    });

    it('updates the diagram in place after an edit', async () => {
        const { editorView } = createEditor();
        await waitFor(() => expect(previews()[0]?.textContent).toBe('v1'));
        const element = previews()[0];

        replaceMermaidSource(editorView, 'graph TD; Orders-->Profit');

        await waitFor(() => expect(previews()[0]?.textContent).toBe('v2'));
        expect(previews()[0]).toBe(element);
    });

    it('keeps each diagram with its own block when a block is added above it', async () => {
        const { editorView } = createEditor();
        await waitFor(() => expect(previews()[0]?.textContent).toBe('v1'));
        const element = previews()[0];

        let start = -1;
        editorView.state.doc.descendants((node, pos) => {
            if (start < 0 && node.type.name === 'codeBlock' && node.attrs.language === 'mermaid') start = pos;
            return start < 0;
        });
        const { schema } = editorView.state;
        const broken = schema.nodes.codeBlock.create({ language: 'mermaid' }, schema.text('graph TD; Broken-'));
        editorView.dispatch(editorView.state.tr.insert(start, broken));

        await waitFor(() => expect(previews()).toHaveLength(2));
        await waitFor(() => expect(parseMock).toHaveBeenCalledWith('graph TD; Broken-'));
        expect(previews()[0].querySelector('svg')).toBeNull();
        expect(previews()[1]).toBe(element);
        expect(previews()[1].textContent).toBe('v1');
    });

    it('does not reuse a diagram for a block pasted over the old one', async () => {
        const { editorView } = createEditor();
        await waitFor(() => expect(previews()[0]?.textContent).toBe('v1'));

        const { start, end } = firstMermaidBlock(editorView);
        const { schema } = editorView.state;
        const pasted = schema.nodes.codeBlock.create({ language: 'mermaid' }, schema.text('graph TD; Pasted-'));
        editorView.dispatch(editorView.state.tr.replaceWith(start, end, pasted));

        await waitFor(() => expect(parseMock).toHaveBeenCalledWith('graph TD; Pasted-'));
        expect(previews()).toHaveLength(1);
        expect(previews()[0].querySelector('svg')).toBeNull();
    });

    it('drops a render that finishes after the source changed', async () => {
        let finishFirstRender: (value: { svg: string }) => void = () => {};
        renderMock.mockImplementationOnce(
            () =>
                new Promise((resolve) => {
                    finishFirstRender = resolve;
                }),
        );
        const { editorView } = createEditor();
        await waitFor(() => expect(renderMock).toHaveBeenCalledTimes(1));

        replaceMermaidSource(editorView, 'graph TD; Orders-->Profit');
        finishFirstRender({ svg: '<svg><text>v1</text></svg>' });
        await new Promise((resolve) => {
            setTimeout(resolve, 0);
        });

        expect(previews()[0]?.textContent).toBe('');
        await waitFor(() => expect(previews()[0]?.textContent).toBe('v2'));
    });

    it('waits for a pause in typing before drawing again', async () => {
        const { editorView } = createEditor();
        await waitFor(() => expect(previews()[0]?.textContent).toBe('v1'));
        vi.useFakeTimers();
        try {
            replaceMermaidSource(editorView, 'graph TD; Orders-->Profit');

            await vi.advanceTimersByTimeAsync(MERMAID_PREVIEW_DELAY_MS - 1);
            expect(renderMock).toHaveBeenCalledTimes(1);

            await vi.advanceTimersByTimeAsync(1);
            expect(renderMock).toHaveBeenCalledTimes(2);
        } finally {
            vi.useRealTimers();
        }
        await waitFor(() => expect(previews()[0]?.textContent).toBe('v2'));
    });

    it('fades the last diagram while the source does not parse', async () => {
        const { editorView } = createEditor();
        await waitFor(() => expect(previews()[0]?.textContent).toBe('v1'));

        replaceMermaidSource(editorView, 'graph TD; Orders-');

        await waitFor(() => expect(previews()[0]).toHaveClass(MERMAID_PREVIEW_STALE_CLASS));
        expect(previews()[0]?.textContent).toBe('v1');
    });

    it('redraws with the dark theme when the option changes', async () => {
        const { manager } = createEditor();
        await waitFor(() => expect(renderMock).toHaveBeenCalledTimes(1));

        manager.getExtension(MermaidPreviewExtension).setOptions({ dark: true });

        await waitFor(() => expect(renderMock).toHaveBeenCalledTimes(2));
        expect(initializeMock).toHaveBeenLastCalledWith(expect.objectContaining({ theme: 'dark' }));
    });

    it('creates a mermaid code block from a typed ```mermaid fence', () => {
        const { editorView } = createEditor('');

        editorView.dispatch(editorView.state.tr.insertText('```mermaid', 1));
        const { from } = editorView.state.selection;
        editorView.someProp('handleTextInput', (handler) => handler(editorView, from, from, ' '));

        expect(editorView.state.doc.firstChild?.type.name).toBe('codeBlock');
        expect(editorView.state.doc.firstChild?.attrs.language).toBe('mermaid');
    });
});
