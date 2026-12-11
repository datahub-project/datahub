import type { ReactNode } from 'react';
import createElementJs from 'react-syntax-highlighter/dist/esm/create-element';

import type { HighlighterNode, HighlighterRendererProps } from '@components/components/CodeBlock/prismLightTypes';

const createElement = createElementJs as unknown as (args: {
    node: HighlighterNode;
    stylesheet: HighlighterRendererProps['stylesheet'];
    useInlineStyles: boolean;
    key: string;
}) => ReactNode;

function isLineNumber(node: HighlighterNode): boolean {
    return !!node.properties?.className?.includes('linenumber');
}

// With wrapLongLines and line numbers, prism-light makes each line a flex row whose items are the
// number and every token, so each token wraps on its own. Give the tokens a single item instead.
function groupLineContent(row: HighlighterNode): HighlighterNode {
    const [first, ...rest] = row.children ?? [];
    if (row.properties?.style?.display !== 'flex' || !first || !isLineNumber(first)) {
        return row;
    }
    return {
        ...row,
        children: [first, { type: 'element', tagName: 'span', properties: { className: [] }, children: rest }],
    };
}

export function renderHighlightedRows({ rows, stylesheet, useInlineStyles }: HighlighterRendererProps): ReactNode[] {
    return rows.map((row, index) =>
        createElement({ node: groupLineContent(row), stylesheet, useInlineStyles, key: `code-line-${index}` }),
    );
}
