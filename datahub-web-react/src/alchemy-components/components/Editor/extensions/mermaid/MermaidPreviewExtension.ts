import { OnSetOptionsProps, PlainExtension, extension } from '@remirror/core';
import { Node as ProsemirrorNode } from 'prosemirror-model';
import { EditorState, Plugin, PluginKey, Transaction } from 'prosemirror-state';
import { Decoration, DecorationSet, EditorView } from 'prosemirror-view';

import { MermaidPreviews } from '@components/components/Editor/extensions/mermaid/mermaidPreviews';

const CODE_BLOCK_NODE = 'codeBlock';
const MERMAID_LANGUAGE = 'mermaid';

type MermaidPreviewOptions = {
    /** Draw diagrams with mermaid's dark theme. */
    dark?: boolean;
};

type MermaidBlock = {
    /** The position of the code block. */
    start: number;
    /** The position right after the code block, where its preview goes. */
    end: number;
    source: string;
};

type TrackedMermaidBlock = MermaidBlock & {
    /** Stays the same while the block is edited or moved by edits around it. */
    id: number;
};

type MermaidPreviewState = {
    blocks: TrackedMermaidBlock[];
    decorations: DecorationSet;
};

/** The non-empty mermaid code blocks in `doc`, in document order. */
export function findMermaidBlocks(doc: ProsemirrorNode): MermaidBlock[] {
    const blocks: MermaidBlock[] = [];
    doc.descendants((node, pos) => {
        if (node.type.name !== CODE_BLOCK_NODE) return true;
        const language = String(node.attrs.language ?? '').toLowerCase();
        if (language === MERMAID_LANGUAGE && node.textContent.trim()) {
            blocks.push({ start: pos, end: pos + node.nodeSize, source: node.textContent });
        }
        return false;
    });
    return blocks;
}

/**
 * Shows a diagram under each mermaid code block while editing. The preview is a widget
 * decoration, so it is not part of the document and never reaches the saved markdown.
 */
class MermaidPreviewExtensionClass extends PlainExtension<MermaidPreviewOptions> {
    private readonly previews = new MermaidPreviews();

    private readonly previewPluginKey = new PluginKey<MermaidPreviewState>('mermaidPreview');

    private view: EditorView | null = null;

    private nextBlockId = 0;

    get name() {
        return 'mermaidPreview' as const;
    }

    createExternalPlugins(): Plugin[] {
        return [
            new Plugin<MermaidPreviewState>({
                key: this.previewPluginKey,
                state: {
                    init: (_, state: EditorState) => this.trackBlocks(state.doc, []),
                    apply: (tr: Transaction, previous: MermaidPreviewState) =>
                        tr.docChanged ? this.trackBlocks(tr.doc, this.mapBlocks(previous.blocks, tr)) : previous,
                },
                props: {
                    decorations: (state: EditorState) => this.previewPluginKey.getState(state)?.decorations,
                },
                view: (view: EditorView) => {
                    this.view = view;
                    this.syncPreviews(view.state);
                    return {
                        update: (updatedView: EditorView) => this.syncPreviews(updatedView.state),
                        destroy: () => {
                            this.view = null;
                            this.previews.destroy();
                        },
                    };
                },
            }),
        ];
    }

    protected onSetOptions(props: OnSetOptionsProps<MermaidPreviewOptions>): void {
        // Redraw with the new theme. The empty transaction runs the plugin view's update.
        if (props.changes.dark.changed && this.view) {
            this.view.dispatch(this.view.state.tr);
        }
    }

    /** Moves each block's start through the edit, dropping blocks the edit deleted. */
    private mapBlocks(blocks: TrackedMermaidBlock[], tr: Transaction): TrackedMermaidBlock[] {
        return blocks.flatMap((block) => {
            // With assoc 1, `deleted` is set when the content after the start, the block itself,
            // was replaced. The pinned prosemirror-transform has no `deletedAfter`.
            const mapped = tr.mapping.mapResult(block.start, 1);
            return mapped.deleted ? [] : [{ ...block, start: mapped.pos }];
        });
    }

    /**
     * Gives each mermaid block in `doc` the id of the block that mapped to its position, or a new
     * one. Previews are keyed by that id, so adding, removing or moving a block never hands its
     * diagram to another block.
     */
    private trackBlocks(doc: ProsemirrorNode, mapped: TrackedMermaidBlock[]): MermaidPreviewState {
        const idsByStart = new Map<number, number>(mapped.map((block) => [block.start, block.id]));
        const blocks = findMermaidBlocks(doc).map((block) => {
            const id = idsByStart.get(block.start) ?? this.nextBlockId++;
            idsByStart.delete(block.start);
            return { ...block, id };
        });
        const decorations = DecorationSet.create(
            doc,
            blocks.map(({ id, end }) =>
                // The key keeps the widget's element across edits, so the diagram
                // updates in place instead of being rebuilt on every keystroke.
                Decoration.widget(end, () => this.previews.createElement(id), {
                    key: `mermaid-preview-${id}`,
                    side: -1,
                    stopEvent: () => true,
                }),
            ),
        );
        return { blocks, decorations };
    }

    private syncPreviews(state: EditorState): void {
        const blocks = this.previewPluginKey.getState(state)?.blocks ?? [];
        this.previews.update(
            blocks.map(({ id, source }) => ({ id, source })),
            Boolean(this.options.dark),
        );
    }
}

const decoratedMermaidPreview = extension<MermaidPreviewOptions>({
    defaultOptions: { dark: false },
    staticKeys: [],
    handlerKeys: [],
    customHandlerKeys: [],
})(MermaidPreviewExtensionClass);

export { decoratedMermaidPreview as MermaidPreviewExtension };
