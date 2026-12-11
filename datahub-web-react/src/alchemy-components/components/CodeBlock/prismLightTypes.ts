import type { CSSProperties, ComponentType, HTMLAttributes, ReactNode } from 'react';
import type { RefractorSyntax } from 'refractor';

export interface HighlighterNode {
    type: 'element' | 'text';
    tagName?: string;
    properties?: { className?: string[]; style?: CSSProperties; [key: string]: unknown };
    children?: HighlighterNode[];
    value?: string;
}

export interface HighlighterRendererProps {
    rows: HighlighterNode[];
    stylesheet: { [key: string]: CSSProperties };
    useInlineStyles: boolean;
}

export interface PrismLightProps {
    language?: string;
    style?: { [key: string]: CSSProperties };
    showLineNumbers?: boolean;
    lineNumberStyle?: CSSProperties;
    wrapLongLines?: boolean;
    wrapLines?: boolean;
    lineProps?: (lineNumber: number) => HTMLAttributes<HTMLElement>;
    customStyle?: CSSProperties;
    renderer?: (props: HighlighterRendererProps) => ReactNode;
    children?: ReactNode;
    className?: string;
}

/**
 * `registerLanguage` ignores `name` and registers `language.displayName`.
 */
export type PrismLightComponent = ComponentType<PrismLightProps> & {
    registerLanguage: (name: string, language: RefractorSyntax) => void;
};
