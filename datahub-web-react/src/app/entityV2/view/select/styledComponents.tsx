import styled from 'styled-components';

import { VIEW_CARD_MIN_WIDTH } from '@app/entityV2/view/select/constants';
import { Text } from '@src/alchemy-components';

export const ViewContainer = styled.div<{
    $selected?: boolean;
    $isShowNavBarRedesign?: boolean;
    $fixedWidth?: boolean;
}>`
    ${(props) =>
        !props.$isShowNavBarRedesign &&
        `
        display: grid;
        grid-template-columns: 0.5fr 90px 20px;
        gap: 10px;
    `}
    cursor: pointer;
    align-items: center;

    ${(props) =>
        props.$isShowNavBarRedesign &&
        `
        padding: 8px;
        border-radius: 8px;
        display: flex;
        background-color: ${props.theme.colors.bg};
        gap: 8px;
        ${
            props.$fixedWidth
                ? `width: ${VIEW_CARD_MIN_WIDTH}px;`
                : `
            width: 100%;
            min-width: ${VIEW_CARD_MIN_WIDTH}px;
            max-width: ${VIEW_CARD_MIN_WIDTH * 2}px;  // double of min-width to fill all available space in grid
        `
        }

        height: 72px;
        border: 1px solid ${props.$selected ? props.theme.colors.borderBrand : props.theme.colors.border};

        :hover {
            border: 1px solid ${props.theme.colors.borderBrand};
            box-shadow: ${props.theme.colors.shadowXs};
        }
    `}
`;

export const ViewIcon = styled.div<{ $selected?: boolean }>`
    border: 1px solid
        ${(props) => (props.$selected ? `${props.theme.colors.borderWhite} !important` : props.theme.colors.border)};
    display: flex;
    align-items: center;
    border-radius: 10px;
    padding: 20px;
    position: relative;
    background: ${(props) => (props.$selected ? props.theme.colors.buttonFillBrand : props.theme.colors.bgHover)};
    &.static {
        border: 1px solid ${(props) => props.theme.colors.borderWhite};
    }
`;

export const ViewIconNavBarRedesign = styled.div<{ $selected?: boolean }>`
    background-color: ${(props) =>
        props.$selected ? props.theme.colors.bgSurfaceBrand : props.theme.colors.bgSurface};
    border-radius: 200px;
    height: 32px;
    width: 32px;
    padding: 0 6px 0 4px;
    display: flex;
    align-items: center;
    justify-content: center;

    svg {
        color: ${(props) => (props.$selected ? props.theme.colors.textBrand : props.theme.colors.textTertiary)};
    }
`;

export const ViewContent = styled.div<{ $isShowNavBarRedesign?: boolean; $fixedWidth?: boolean }>`
    ${(props) => !props.$isShowNavBarRedesign && 'min-width: 100px;'}
    ${(props) =>
        props.$isShowNavBarRedesign &&
        `
        color: ${props.theme.colors.text};
        min-width: 160px;
        ${!props.$fixedWidth && 'width: 100%;'}
    `}
`;

type NavBarRedesignProps = { $isShowNavBarRedesign?: boolean };

const ellipsis = `
    white-space: nowrap;
    text-overflow: ellipsis;
    overflow: hidden;
`;

export const ViewLabel = styled(Text).attrs<NavBarRedesignProps>((props) => ({
    type: 'div',
    size: 'md',
    weight: 'normal',
    color: props.$isShowNavBarRedesign ? 'text' : 'inherit',
}))<NavBarRedesignProps>`
    ${ellipsis}
    line-height: 18px;
`;

export const CardViewLabel = styled(Text).attrs<NavBarRedesignProps>((props) => ({
    type: 'div',
    size: props.$isShowNavBarRedesign ? 'lg' : 'md',
    weight: props.$isShowNavBarRedesign ? 'bold' : 'normal',
    color: props.$isShowNavBarRedesign ? 'text' : 'inherit',
}))<NavBarRedesignProps>`
    ${ellipsis}
    line-height: 18px;
`;

export const ViewDescription = styled(Text).attrs<NavBarRedesignProps>((props) => ({
    type: 'div',
    size: props.$isShowNavBarRedesign ? 'md' : 'inherit',
    weight: props.$isShowNavBarRedesign ? 'medium' : 'normal',
    color: props.$isShowNavBarRedesign ? 'textSecondary' : 'inherit',
}))<NavBarRedesignProps>`
    ${(props) => !props.$isShowNavBarRedesign && 'opacity: 0.5;'}
    ${ellipsis}
`;
