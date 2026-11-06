import { Button } from '@components';
import styled from 'styled-components';

export const BaseButton = styled(Button)`
    &&& {
        display: flex;
        align-items: center;
        justify-content: center;
        border: none;
        box-shadow: none;
        border-radius: 50%;
        padding: 0;
        width: 24px;
        height: 24px;
        font-size: 24px;
        color: ${(props) => props.theme.colors.icon};
    }
`;

export const RotatingButton = styled(BaseButton)<{ deg: number }>`
    transform: rotate(${(props) => props.deg}deg);
    transition: transform 250ms;
`;

export const BodyGridExpander = styled.div<{ isOpen: boolean }>`
    display: grid;
    grid-template-rows: ${(props) => (props.isOpen ? '1fr' : '0fr')};
    transition: grid-template-rows 250ms;
    overflow: hidden;
    max-width: 100%;
    position: relative;
`;

export const BodyContainer = styled.div`
    min-height: 0;
    position: relative;
    max-width: 100%;
    overflow: hidden;
`;

export const WhiteButton = styled(Button)`
    background-color: ${(props) => props.theme.colors.bg};
    color: ${(props) => props.theme.colors.textBrand};
    text-shadow: none;
`;
