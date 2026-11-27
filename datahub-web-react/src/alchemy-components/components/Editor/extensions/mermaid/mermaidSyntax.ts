import type { RefractorSyntax } from 'refractor/core';

/**
 * A small Prism grammar for mermaid. refractor has none, and Remirror's code block only
 * accepts a language refractor knows: without it, typing ```mermaid creates a `markup`
 * block and the language picker cannot offer mermaid.
 */
function mermaid(prism: Parameters<RefractorSyntax>[0]): void {
    // eslint-disable-next-line no-param-reassign -- Prism grammars register by assigning to `languages`
    prism.languages.mermaid = {
        comment: /%%.*/,
        string: { pattern: /"[^"\r\n]*"/, greedy: true },
        keyword:
            /\b(?:graph|flowchart|sequenceDiagram|classDiagram|stateDiagram(?:-v2)?|erDiagram|journey|gantt|pie|gitGraph|mindmap|timeline|quadrantChart|requirementDiagram|subgraph|end|participant|actor|loop|alt|else|opt|par|and|critical|break|rect|note|over|title|section|class|state|direction|style|classDef|linkStyle|click)\b/,
        constant: /\b(?:TB|TD|BT|RL|LR)\b/,
        operator: /<?[-=.]{2,}[>x)o]?|<?-->>|-x|--x|-\)|~~~|\|/,
        punctuation: /[[\](){};:,]/,
    };
}
mermaid.displayName = 'mermaid';
mermaid.aliases = [] as string[];

export const mermaidSyntax: RefractorSyntax = mermaid;
