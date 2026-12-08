import React from 'react';
import styled from 'styled-components';

const ActionsContainer = styled.div<{ $fullWidth?: boolean; $align: ActionsBarAlign }>`
    display: flex;
    align-items: center;
    gap: 8px;
    border-radius: 12px;
    box-shadow: ${(props) => props.theme.colors.shadowMd};

    background-color: ${(props) => props.theme.colors.bg};
    position: absolute;
    bottom: 2px;

    ${({ $fullWidth }) =>
        $fullWidth
            ? `
                /* Flush to the container edges with no radius of its own, so the page card's
                   own border-radius + overflow does the clipping and the bar reads as part of it. */
                left: 0;
                right: 0;
                bottom: 0;
                border-radius: 0;
                padding: 12px 20px;
                justify-content: space-between;
              `
            : `
                padding: 4px;
                justify-content: center;
                width: fit-content;
              `}
    ${({ $fullWidth, $align }) =>
        !$fullWidth &&
        ($align === 'start'
            ? `
                left: 12px;
                bottom: 12px;
              `
            : `
                left: 50%;
                align-self: center;
                transform: translateX(-55%);
              `)}
`;

type ActionsBarAlign = 'center' | 'start';

export type ActionsBarProps = {
    children?: React.ReactNode;
    dataTestId?: string;
    /** Stretch the bar across its container and space children apart, instead of a centered pill. */
    fullWidth?: boolean;
    /** Where a pill-shaped bar sits along the bottom: centered, or at the start (left) corner. */
    align?: ActionsBarAlign;
};

export const ActionsBar = ({ children, dataTestId, fullWidth, align = 'center' }: ActionsBarProps) => {
    return (
        <ActionsContainer data-testid={dataTestId} $fullWidth={fullWidth} $align={align}>
            {children}
        </ActionsContainer>
    );
};
