import styled from 'styled-components';

import { FormLayout } from '@components/components/Form/types';
import { ErrorMessage, HelperText, Label, Required } from '@components/components/Input/components';

export const FormElement = styled.form<{ $layout: FormLayout }>`
    display: flex;
    flex-direction: ${(props) => (props.$layout === 'inline' ? 'row' : 'column')};
    flex-wrap: ${(props) => (props.$layout === 'inline' ? 'wrap' : 'nowrap')};
    gap: ${(props) => (props.$layout === 'inline' ? '12px' : '0')};
    align-items: ${(props) => (props.$layout === 'inline' ? 'flex-start' : 'stretch')};
`;

export const ItemContainer = styled.div<{ $layout: FormLayout }>`
    display: flex;
    flex-direction: ${(props) => (props.$layout === 'horizontal' ? 'row' : 'column')};
    align-items: ${(props) => (props.$layout === 'horizontal' ? 'baseline' : 'stretch')};
    gap: ${(props) => (props.$layout === 'horizontal' ? '12px' : '0')};
    margin-bottom: ${(props) => (props.$layout === 'inline' ? '0' : '16px')};
`;

export const LabelRow = styled(Label)<{ $layout: FormLayout }>`
    display: flex;
    align-items: center;
    gap: 2px;
    flex: ${(props) => (props.$layout === 'horizontal' ? '0 0 auto' : 'none')};
`;

export const LabelText = styled.span`
    display: inline-flex;
    align-items: center;
`;

export const RequiredMark = styled(Required)`
    margin-left: 2px;
`;

export const TooltipIcon = styled.span`
    display: inline-flex;
    margin-left: 4px;
    color: ${(props) => props.theme.colors.icon};
    cursor: help;
`;

export const ControlSlot = styled.div`
    display: flex;
    flex-direction: column;
    flex: 1;
    min-width: 0;
`;

export const FieldErrors = styled(ErrorMessage)`
    margin-top: 4px;
`;

export const ExtraText = styled(HelperText)`
    margin-top: 4px;
`;
