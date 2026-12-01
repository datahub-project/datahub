import React, { useEffect, useState } from 'react';
import styled, { useTheme } from 'styled-components';

import {
    nextMermaidRenderId,
    renderMermaidSvg,
    sanitizeMermaidSvg,
} from '@components/components/MermaidDiagram/mermaidRenderer';

const DARK_THEME_ID = 'themeV2Dark';

const DiagramContainer = styled.div`
    display: flex;
    justify-content: center;
    padding: 16px;
    overflow-x: auto;

    & svg {
        max-width: 100%;
        height: auto;
    }
`;

const FallbackPre = styled.pre`
    margin: 0;
    padding: 16px;
    font-family: 'Monaco', 'Menlo', 'Ubuntu Mono', monospace;
    font-size: 14px;
    line-height: 18px;
    color: ${(props) => props.theme.colors.text};
    white-space: pre-wrap;
    word-break: break-word;
`;

type Props = {
    /** The mermaid source, for example `graph TD; A-->B`. */
    content: string;
    /** Shown while the diagram renders and when the source does not parse. Defaults to the source as text. */
    fallback?: React.ReactNode;
    className?: string;
};

/**
 * Renders mermaid source as an inline SVG diagram. Until the diagram is ready, or if the
 * source is invalid, it shows the fallback, so a broken diagram never hides its source.
 */
export function MermaidDiagram({ content, fallback, className }: Props) {
    const theme = useTheme();
    const dark = theme?.id === DARK_THEME_ID;
    // The source each svg was drawn from, so a diagram for old content is never shown for new content.
    // A theme switch keeps the old svg until the redraw lands, to avoid flashing the fallback.
    const [diagram, setDiagram] = useState<{ source: string; svg: string } | null>(null);

    useEffect(() => {
        let cancelled = false;
        renderMermaidSvg(content, dark, nextMermaidRenderId())
            .then((rendered) => {
                if (!cancelled) setDiagram({ source: content, svg: sanitizeMermaidSvg(rendered) });
            })
            .catch(() => {
                if (!cancelled) setDiagram(null);
            });
        return () => {
            cancelled = true;
        };
    }, [content, dark]);

    if (diagram?.source === content) {
        return <DiagramContainer className={className} dangerouslySetInnerHTML={{ __html: diagram.svg }} />;
    }
    return <>{fallback ?? <FallbackPre className={className}>{content}</FallbackPre>}</>;
}
