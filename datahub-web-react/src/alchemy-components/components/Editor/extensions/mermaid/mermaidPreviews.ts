import {
    MERMAID_PREVIEW_CLASS,
    MERMAID_PREVIEW_STALE_CLASS,
} from '@components/components/Editor/extensions/mermaid/constants';
import {
    nextMermaidRenderId,
    renderMermaidSvg,
    sanitizeMermaidSvg,
} from '@components/components/MermaidDiagram/mermaidRenderer';

// Waits for a pause in typing before drawing again, so each keystroke does not run mermaid.
export const MERMAID_PREVIEW_DELAY_MS = 300;

type Preview = {
    element: HTMLElement | null;
    source: string | null;
    dark: boolean;
    /** The last diagram that drew, already sanitized. */
    svg: string | null;
    stale: boolean;
    timer: ReturnType<typeof setTimeout> | undefined;
    /** Bumped by every render and discard, so a render that finishes late drops its result. */
    version: number;
};

function newPreview(): Preview {
    return { element: null, source: null, dark: false, svg: null, stale: false, timer: undefined, version: 0 };
}

function showPreview(preview: Preview): void {
    const { element, svg, stale } = preview;
    if (!element) return;
    element.innerHTML = svg ?? '';
    element.classList.toggle(MERMAID_PREVIEW_STALE_CLASS, stale && Boolean(svg));
}

export type MermaidPreviewBlock = {
    /** A stable id for the code block, so its preview follows it when blocks are added or removed. */
    id: number;
    source: string;
};

/**
 * The diagram previews shown under the mermaid code blocks of one editor, keyed by block id.
 *
 * Each preview keeps its last good diagram. While the source does not parse, for example
 * halfway through typing an edge, the old diagram stays and fades instead of disappearing,
 * so the page does not jump on every keystroke.
 */
export class MermaidPreviews {
    private previews = new Map<number, Preview>();

    /** A new element for the preview of block `id`, showing its last diagram if it has one. */
    createElement(id: number): HTMLElement {
        const preview = this.get(id);
        const element = document.createElement('div');
        element.className = MERMAID_PREVIEW_CLASS;
        preview.element = element;
        showPreview(preview);
        return element;
    }

    /** Draws each preview whose source or theme changed, and drops previews of removed blocks. */
    update(blocks: readonly MermaidPreviewBlock[], dark: boolean): void {
        const ids = new Set<number>();
        blocks.forEach(({ id, source }) => {
            ids.add(id);
            const preview = this.get(id);
            if (preview.source === source && preview.dark === dark) return;
            const firstDraw = preview.source === null;
            preview.source = source;
            preview.dark = dark;
            // A render of the old source that finishes after this must not draw over the new one.
            preview.version += 1;
            clearTimeout(preview.timer);
            preview.timer = setTimeout(() => this.render(id), firstDraw ? 0 : MERMAID_PREVIEW_DELAY_MS);
        });
        Array.from(this.previews.keys())
            .filter((id) => !ids.has(id))
            .forEach((id) => this.discard(id));
    }

    destroy(): void {
        Array.from(this.previews.keys()).forEach((id) => this.discard(id));
    }

    private get(id: number): Preview {
        let preview = this.previews.get(id);
        if (!preview) {
            preview = newPreview();
            this.previews.set(id, preview);
        }
        return preview;
    }

    private discard(id: number): void {
        const preview = this.previews.get(id);
        if (!preview) return;
        clearTimeout(preview.timer);
        preview.version += 1;
        preview.element = null;
        this.previews.delete(id);
    }

    private render(id: number): void {
        const preview = this.previews.get(id);
        if (!preview || preview.source === null) return;
        preview.version += 1;
        const { version, source, dark } = preview;
        const isCurrent = () => preview.version === version;
        renderMermaidSvg(source, dark, nextMermaidRenderId())
            .then((svg) => {
                if (!isCurrent()) return;
                preview.svg = sanitizeMermaidSvg(svg);
                preview.stale = false;
                showPreview(preview);
            })
            .catch(() => {
                if (!isCurrent()) return;
                preview.stale = true;
                showPreview(preview);
            });
    }
}
