import React, { useEffect, useRef, useState } from 'react';
import styled from 'styled-components';

import { Tooltip, TooltipProps } from '@components/components/Tooltip';

const TextWrapper = styled.span`
    display: block;
    max-width: 100%;
    overflow: hidden;
    text-overflow: ellipsis;
`;

interface Props {
    text: string;
    className?: string;
    /**
     * Overrides for the tooltip that shows the full text, such as a z-index above an open dropdown
     * or `maxLines={0}` to show long text in full.
     */
    tooltipProps?: Omit<TooltipProps, 'title' | 'overlay' | 'children'>;
}

// Memoized: menus render one per item and re-render them on every hover.
export const OverflowText = React.memo(({ text, className, tooltipProps }: Props) => {
    const textRef = useRef<HTMLSpanElement>(null);
    const [isTruncated, setIsTruncated] = useState(false);

    useEffect(() => {
        const el = textRef.current;
        if (el) {
            setIsTruncated(el.scrollWidth > el.clientWidth);
        }
    }, [text]);

    return (
        <Tooltip {...tooltipProps} title={isTruncated ? text : undefined}>
            <TextWrapper ref={textRef} className={className}>
                {text}
            </TextWrapper>
        </Tooltip>
    );
});

OverflowText.displayName = 'OverflowText';
