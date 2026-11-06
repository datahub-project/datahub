import { Button, OverflowText } from '@components';
import styled from 'styled-components';

export const SearchFilterLabel = styled(Button).attrs<{ $isActive: boolean }>((props) => ({
    variant: props.$isActive ? 'secondary' : 'text',
    color: props.$isActive ? 'primary' : 'gray',
}))<{ $isActive: boolean }>`
    display: flex;
    align-items: center;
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

export const TextButton = styled(Button).attrs({ variant: 'text', color: 'primary' } as const)<{
    marginTop?: number;
    height?: number;
}>`
    margin-top: ${(props) => (props.marginTop !== undefined ? `${props.marginTop}px` : '8px')};
    ${(props) => props.height !== undefined && `height: ${props.height}px;`}
`;

export const Label = styled(OverflowText)`
    max-width: 150px;
    white-space: nowrap;
`;
