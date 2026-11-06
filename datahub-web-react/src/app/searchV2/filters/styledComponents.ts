import { Button, OverflowText } from '@components';
import styled from 'styled-components';

export const SearchFilterLabel = styled(Button).attrs({ variant: 'text', color: 'gray' } as const)<{
    $isActive: boolean;
}>`
    height: 32px;
    padding: 4px 15px;
    gap: 0;
    background-color: ${(props) => props.theme.colors.bg};
    font-size: 14px;
    font-weight: 700;
    border: none;
    border-radius: 8px;
    display: flex;
    align-items: center;
    box-shadow: none;
    color: ${(props) => props.theme.colors.text};
    &&:hover,
    &&:focus {
        background-color: ${(props) => props.theme.colors.bgHover};
    }
    ${(props) =>
        props.$isActive &&
        `
        && {
            background-color: ${props.theme.colors.bgSelectedSubtle};
            border: 1px solid ${props.theme.colors.borderSelected};
            color: ${props.theme.colors.textSelected};
        }
        &&:hover,
        &&:focus {
            background-color: ${props.theme.colors.bgSelected};
        }
    `}
`;

export const MoreFilterOptionLabel = styled.div<{ $isActive: boolean; isOpen?: boolean }>`
    padding: 5px 12px;
    font-size: 14px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    cursor: pointer;

    max-width: 100%;
    &:hover {
        background-color: ${(props) => props.theme.colors.bgHover};
    }

    ${(props) => props.$isActive && `color: ${props.theme.colors.textSelected};`}
    ${(props) => props.isOpen && `background-color: ${props.theme.colors.bgHover};`}
`;

export const TextButton = styled(Button).attrs({ variant: 'text' } as const)<{ marginTop?: number; height?: number }>`
    color: ${(p) => p.theme.colors.textBrand};
    height: 32px;
    padding: 0px 6px;
    font-weight: 400;
    margin-top: ${(props) => (props.marginTop !== undefined ? `${props.marginTop}px` : '8px')};
    ${(props) => props.height !== undefined && `height: ${props.height}px;`}

    &:hover {
        background-color: ${(props) => props.theme.colors.bg};
    }
`;

export const Label = styled(OverflowText)`
    max-width: 150px;
    white-space: nowrap;
`;
