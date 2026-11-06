import { Icon, OverflowText, Text } from '@components';
import React from 'react';
import styled from 'styled-components';

import { TextProps } from '@components/components/Text/types';

import VectorBackground from '@images/homepage-vector.svg?react';

export const PageWrapper = styled.div`
    width: 100%;
    height: 100%;
    overflow: auto;
    &::-webkit-scrollbar {
        display: none;
    }
    display: flex;
    flex-direction: column;
    align-items: center;
`;

export const HomePageContainer = styled.div`
    position: relative;
    flex: 1;
    overflow: hidden;
    border-radius: 12px;
    box-shadow: ${(props) => props.theme.colors.shadowLg};
    background-color: ${(props) => props.theme.colors.bg};
`;

export const StyledVectorBackground = styled(VectorBackground)`
    position: absolute;
    width: 100%;
    height: 100%;
    z-index: 0;
    transform: rotate(0deg);
    pointer-events: none;
    border-radius: 12px;
    background-color: ${(props) => props.theme.colors.bg};
    ${(props) => props.theme.id === 'themeV2Dark' && 'opacity: 0;'}
`;

export const contentWidth = (additionalWidth = 0) => `
    width: calc(75% + ${additionalWidth}px);

    @media (max-width: 1500px) {
        width: calc(85% + ${additionalWidth}px);
    }
    @media (max-width: 1250px) {
        width: 100%;
    }
`;

export const ContentContainer = styled.div`
    z-index: 1;
    padding: 24px 0 16px 0;
    height: 100%;
    display: flex;
    flex-direction: column;
    justify-content: flex-start;
    align-items: center;
    ${contentWidth(0)}
`;

export const CenteredContainer = styled.div`
    max-width: 1600px; // could simply increase this - ask in design review
    width: 100%;
    padding: 0 8px 16px 8px;
`;

export const ContentDiv = styled.div`
    display: flex;
    flex-direction: column;
    gap: 8px;
    overflow-y: auto;
`;

export const StyledIcon = styled(Icon)`
    :hover {
        cursor: pointer;
    }
`;

export const LoaderContainer = styled.div`
    display: flex;
    height: 100%;
    height: 200px;
`;

export const EmptyContainer = styled.div`
    display: flex;
    width: 100%;
    height: 200px;
    justify-content: center;
    align-items: center;
`;

export const FloatingRightHeaderSection = styled.div`
    position: absolute;
    display: flex;
    flex-direction: row;
    align-items: center;
    gap: 8px;
    padding-right: 16px;
    right: 0px;
    top: 0px;
    height: 100%;
`;

type EllipsisTextProps = TextProps & {
    // Only `ellipsis` itself (show a tooltip when truncated) and `showArrow` are honoured; the tooltip
    // keeps OverflowText's default look. The other fields stay for callers that still pass them.
    ellipsis?: {
        tooltip?: {
            showArrow?: boolean;
            color?: string;
            overlayInnerStyle?: React.CSSProperties;
        };
    };
};

const TruncatingText = styled(Text)`
    display: block;
    min-width: 0;
    max-width: 100%;
    white-space: nowrap;
`;

function EllipsisText({ ellipsis, children, ...textProps }: EllipsisTextProps) {
    return React.createElement(
        TruncatingText,
        { type: 'span', ...textProps },
        React.createElement(
            OverflowText,
            { showTooltip: !!ellipsis, showArrow: ellipsis?.tooltip?.showArrow },
            children,
        ),
    );
}

export const NameContainer = ({ ellipsis, ...props }: EllipsisTextProps) =>
    React.createElement(EllipsisText, { size: 'lg', weight: 'bold', color: 'text', ...props, ellipsis });

export const DescriptionContainer = ({ ellipsis, ...props }: EllipsisTextProps) =>
    React.createElement(EllipsisText, { size: 'sm', color: 'textSecondary', ...props, ellipsis });
