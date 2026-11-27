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

/**
 * The diagram previews shown under the mermaid code blocks of one editor, in document order.
 *
 * Each preview keeps its last good diagram. While the source does not parse, for example
 * halfway through typing an edge, the old diagram stays and fades instead of disappearing,
 * so the page does not jump on every keystroke.
 */
export class MermaidPreviews {
    private previews: Preview[] = [];

    /** A new element for the preview at `index`, showing its last diagram if it has one. */
    createElement(index: number): HTMLElement {
        const preview = this.get(index);
        const element = document.createElement('div');
        element.className = MERMAID_PREVIEW_CLASS;
        preview.element = element;
        showPreview(preview);
        return element;
    }

    /** Draws each preview whose source or theme changed, and drops previews past the last block. */
    update(sources: readonly string[], dark: boolean): void {
        sources.forEach((source, index) => {
            const preview = this.get(index);
            if (preview.source === source && preview.dark === dark) return;
            const firstDraw = preview.source === null;
            preview.source = source;
            preview.dark = dark;
            clearTimeout(preview.timer);
            preview.timer = setTimeout(() => this.render(index), firstDraw ? 0 : MERMAID_PREVIEW_DELAY_MS);
        });
        for (let index = sources.length; index < this.previews.length; index += 1) {
            this.discard(index);
        }
        this.previews.length = Math.min(this.previews.length, sources.length);
    }

    destroy(): void {
        this.previews.forEach((_, index) => this.discard(index));
        this.previews = [];
    }

    private get(index: number): Preview {
        if (!this.previews[index]) this.previews[index] = newPreview();
        return this.previews[index];
    }

    private discard(index: number): void {
        const preview = this.previews[index];
        if (!preview) return;
        clearTimeout(preview.timer);
        preview.version += 1;
        preview.element = null;
    }

    private render(index: number): void {
        const preview = this.previews[index];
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
