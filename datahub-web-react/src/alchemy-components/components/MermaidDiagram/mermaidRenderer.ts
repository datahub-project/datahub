import DOMPurify from 'dompurify';

type Mermaid = typeof import('mermaid').default;

// mermaid is large, so it is only loaded the first time a diagram renders.
let mermaidPromise: Promise<Mermaid> | null = null;
function loadMermaid(): Promise<Mermaid> {
    if (!mermaidPromise) {
        mermaidPromise = import('mermaid')
            .then((mod) => mod.default)
            .catch((error) => {
                // Forget a failed chunk load (e.g. after a deploy) so the next render retries it.
                mermaidPromise = null;
                throw error;
            });
    }
    return mermaidPromise;
}

// initialize() mutates mermaid's global config, so it only runs when the theme changes.
let initializedDark: boolean | null = null;
async function getMermaid(dark: boolean): Promise<Mermaid> {
    const mermaid = await loadMermaid();
    if (initializedDark !== dark) {
        mermaid.initialize({
            startOnLoad: false,
            securityLevel: 'strict',
            // Draw labels as SVG <text>. mermaid's default puts them in HTML inside
            // <foreignObject>, which sanitizeMermaidSvg strips, leaving every node blank.
            htmlLabels: false,
            theme: dark ? 'dark' : 'default',
        });
        initializedDark = dark;
    }
    return mermaid;
}

let renderCounter = 0;

/** A new element id for each render. mermaid keys its temp nodes by id, so reusing one collides. */
export function nextMermaidRenderId(): string {
    renderCounter += 1;
    return `mermaid-diagram-${renderCounter}`;
}

// mermaid.render() draws inside temp nodes (div#d{id} > svg#{id}) appended to document.body
// and only removes them when it succeeds, so a failed render leaves a stray svg on the page.
// Its state is also global, so overlapping renders can corrupt each other. Renders therefore
// run one at a time, and the temp nodes are always removed when a render settles.
let renderChain: Promise<unknown> = Promise.resolve();

/**
 * Renders mermaid source to an SVG string.
 *
 * @param source - The mermaid source, for example `graph TD; A-->B`
 * @param dark - Whether to use mermaid's dark theme
 * @param renderId - A unique element id from {@link nextMermaidRenderId}
 * @returns The unsanitized SVG markup; rejects when the source does not parse
 */
export function renderMermaidSvg(source: string, dark: boolean, renderId: string): Promise<string> {
    const run = async (): Promise<string> => {
        const mermaid = await getMermaid(dark);
        try {
            await mermaid.parse(source);
            const { svg } = await mermaid.render(renderId, source);
            return svg;
        } finally {
            document.getElementById(`d${renderId}`)?.remove();
            // A rendered diagram is never a direct child of <body>, so this only removes
            // mermaid's own temp svg.
            const stray = document.getElementById(renderId);
            if (stray && stray.parentElement === document.body) {
                stray.remove();
            }
        }
    };
    const result = renderChain.then(run, run);
    renderChain = result.catch(() => undefined);
    return result;
}

/**
 * Sanitizes mermaid's SVG output before it is put in the page. mermaid already sanitizes
 * under `securityLevel: 'strict'`; this is a second layer, since diagram source can come
 * from imported documents.
 */
export function sanitizeMermaidSvg(svg: string): string {
    return DOMPurify.sanitize(svg, { USE_PROFILES: { svg: true, svgFilters: true } });
}
