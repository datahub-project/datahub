import { Button } from '@components';
import styled from 'styled-components';

export const StyledPanelButton = styled(Button).attrs({
    variant: 'text',
    color: 'gray',
})<{ $showText?: boolean }>`
    margin: 2px 0;
    display: flex;
    align-items: center;
    justify-content: ${({ $showText }) => ($showText ? 'flex-start' : 'center')};
    width: 100%;
    gap: 8px;
    white-space: nowrap;
`;
