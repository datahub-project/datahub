import React, { useLayoutEffect, useRef, useState } from 'react';
import styled, { useTheme } from 'styled-components';

import { customPillColors, relationshipColor } from '@app/ontologyGraph/relationshipColor';
import { Badge, Pill, Tooltip } from '@src/alchemy-components';

const MAX_WIDTH_PX = 200;

// A relationship's name is free text; past this width it is cut short and shown in full on hover.
// The hover is taken here because a pill that isn't clickable ignores the pointer.
const PillBox = styled.span`
    display: inline-flex;
    min-width: 0;
    max-width: ${MAX_WIDTH_PX}px;
`;

type Props = {
    label: string;
    /** How many relationships of this type, shown inside the pill after the label. */
    count?: number;
    /** Omitted for a pill that stands for no one relationship type; it stays neutral. */
    colorIndex?: number;
    customColor?: string;
    size: 'xs' | 'sm';
    dataTestId?: string;
    /** Makes the pill a toggle button, pressed when `selected`. */
    onClick?: () => void;
    selected?: boolean;
};

/** A relationship type's pill, in the color its edges are drawn in. */
export default function RelationshipTypePill({
    label,
    count,
    colorIndex,
    customColor,
    size,
    dataTestId,
    onClick,
    selected,
}: Props) {
    const theme = useTheme();
    const pillRef = useRef<HTMLDivElement>(null);
    const [isCutShort, setIsCutShort] = useState(false);
    // Measured up front, and again whenever the pill is laid out anew: the tooltip only listens for
    // a hover once it has something to show.
    useLayoutEffect(() => {
        const pill = pillRef.current;
        if (!pill) return undefined;
        const measure = () =>
            setIsCutShort(Array.from(pill.children).some((part) => part.scrollWidth > part.clientWidth));
        measure();
        const observer = new ResizeObserver(measure);
        observer.observe(pill);
        return () => observer.disconnect();
    }, [label, count, size]);
    // The color tints the pill the way glossary term and tag colors tint theirs, with the text adjusted
    // until it meets AA contrast, since a picked color can be too close to the surface.
    const customStyle =
        colorIndex === undefined
            ? undefined
            : customPillColors(relationshipColor(theme, colorIndex, customColor), theme.colors.text, theme.colors.bg);
    return (
        <Tooltip title={isCutShort ? label : undefined}>
            <PillBox>
                <Pill
                    ref={pillRef}
                    label={label}
                    size={size}
                    variant="squareFilled"
                    color="gray"
                    customStyle={customStyle}
                    clickable={!!onClick}
                    onPillClick={
                        onClick &&
                        ((e) => {
                            onClick();
                            // A keyboard press arrives as a click with no detail, and keeps focus on the pill.
                            if (e.detail > 0) e.currentTarget.blur();
                        })
                    }
                    aria-pressed={onClick ? !!selected : undefined}
                    dataTestId={dataTestId}
                    customRightIconRenderer={
                        count === undefined ? undefined : () => <Badge count={count} size="xs" clickable={false} />
                    }
                />
            </PillBox>
        </Tooltip>
    );
}
