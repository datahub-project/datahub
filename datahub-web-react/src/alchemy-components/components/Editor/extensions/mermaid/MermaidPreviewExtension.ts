import { OnSetOptionsProps, PlainExtension, extension } from '@remirror/core';
import { Node as ProsemirrorNode } from 'prosemirror-model';
import { EditorState, Plugin, PluginKey } from 'prosemirror-state';
import { Decoration, DecorationSet, EditorView } from 'prosemirror-view';

import { MermaidPreviews } from '@components/components/Editor/extensions/mermaid/mermaidPreviews';

const CODE_BLOCK_NODE = 'codeBlock';
const MERMAID_LANGUAGE = 'mermaid';

type MermaidPreviewOptions = {
    /** Draw diagrams with mermaid's dark theme. */
    dark?: boolean;
};

type MermaidBlock = {
    /** The position right after the code block, where its preview goes. */
    end: number;
    source: string;
};

/** The non-empty mermaid code blocks in `doc`, in document order. */
export function findMermaidBlocks(doc: ProsemirrorNode): MermaidBlock[] {
    const blocks: MermaidBlock[] = [];
    doc.descendants((node, pos) => {
        if (node.type.name !== CODE_BLOCK_NODE) return true;
        const language = String(node.attrs.language ?? '').toLowerCase();
        if (language === MERMAID_LANGUAGE && node.textContent.trim()) {
            blocks.push({ end: pos + node.nodeSize, source: node.textContent });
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

    private view: EditorView | null = null;

    private cachedDoc: ProsemirrorNode | null = null;

    private cachedBlocks: MermaidBlock[] = [];

    private cachedDecorations: DecorationSet = DecorationSet.empty;

    get name() {
        return 'mermaidPreview' as const;
    }

    createExternalPlugins(): Plugin[] {
        return [
            new Plugin({
                key: new PluginKey(this.name),
                props: {
                    decorations: (state: EditorState) => this.decorationsFor(state.doc),
                },
                view: (view: EditorView) => {
                    this.view = view;
                    this.syncPreviews(view.state.doc);
                    return {
                        update: (updatedView: EditorView) => this.syncPreviews(updatedView.state.doc),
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

    private blocksFor(doc: ProsemirrorNode): MermaidBlock[] {
        if (doc !== this.cachedDoc) {
            this.cachedDoc = doc;
            this.cachedBlocks = findMermaidBlocks(doc);
            this.cachedDecorations = DecorationSet.create(
                doc,
                this.cachedBlocks.map((block, index) =>
                    // The key keeps the widget's element across edits, so the diagram
                    // updates in place instead of being rebuilt on every keystroke.
                    Decoration.widget(block.end, () => this.previews.createElement(index), {
                        key: `mermaid-preview-${index}`,
                        side: -1,
                        stopEvent: () => true,
                    }),
                ),
            );
        }
        return this.cachedBlocks;
    }

    private decorationsFor(doc: ProsemirrorNode): DecorationSet {
        this.blocksFor(doc);
        return this.cachedDecorations;
    }

    private syncPreviews(doc: ProsemirrorNode): void {
        this.previews.update(
            this.blocksFor(doc).map((block) => block.source),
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
