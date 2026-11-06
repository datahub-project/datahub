import { OverflowText, Text } from '@components';
import React from 'react';
import styled from 'styled-components';

const SecondaryText = styled(Text)<{ $ellipsis?: boolean }>`
    white-space: nowrap;
    ${(props) =>
        props.$ellipsis &&
        `
            display: block;
            min-width: 0;
            max-width: 100%;
        `}
`;

type Props = {
    children: React.ReactNode;
    className?: string;
    ellipsis?: boolean;
    showTooltipIfTruncated?: boolean;
};

export default function ModuleSecondaryText({ children, className, ellipsis, showTooltipIfTruncated }: Props) {
    return (
        <SecondaryText type="span" size="sm" color="textSecondary" className={className} $ellipsis={ellipsis}>
            {ellipsis ? (
                <OverflowText showTooltip={!!showTooltipIfTruncated} showArrow={false}>
                    {children}
                </OverflowText>
            ) : (
                children
            )}
        </SecondaryText>
    );
}
