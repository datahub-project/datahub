import { Pill } from '@components';
import React from 'react';
import styled from 'styled-components';

import { generateColor } from '@app/entityV2/shared/components/styled/StyledTag';

const ColorDot = styled.span<{ $background: string }>`
    display: inline-block;
    flex-shrink: 0;
    width: 8px;
    height: 8px;
    background: ${(props) => props.$background};
    border-radius: 100em;
    margin-right: 4px;
`;

const StyledPill = styled(Pill)<{ $highlightTag?: boolean; $fontSize?: number }>`
    ${(props) =>
        props.$highlightTag &&
        `
            &&& {
                background: ${props.theme.colors.bgSurfaceBrand};
                border: 1px solid ${props.theme.colors.borderBrand};
            }
        `}
    ${(props) => props.$fontSize && `font-size: ${props.$fontSize}px;`}
`;

type Props = {
    $color: any;
    $colorHash?: string;
    fontSize?: number;
    $highlightTag?: boolean;
    className?: string;
    children?: React.ReactNode;
};

export function StyledTag({ $color, $colorHash, fontSize, $highlightTag, className, children }: Props) {
    const dotColor = $colorHash && ($color === null || $color === undefined ? generateColor.hex($colorHash) : $color);
    return (
        <StyledPill
            label={typeof children === 'string' ? children : ''}
            showLabel={typeof children === 'string'}
            variant="outline"
            color="gray"
            size="sm"
            className={className}
            $highlightTag={$highlightTag}
            $fontSize={fontSize}
            customIconRenderer={dotColor ? () => <ColorDot $background={dotColor} /> : undefined}
            customRightIconRenderer={typeof children === 'string' ? undefined : () => children}
        />
    );
}
