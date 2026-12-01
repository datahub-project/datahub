import { Icon, Text, Tooltip } from '@components';
import { Question } from '@phosphor-icons/react/dist/csr/Question';
import React from 'react';
import styled from 'styled-components';

const LabelContainer = styled.span`
    display: inline-flex;
    gap: 4px;
    align-items: center;
`;

const TooltipIcon = styled(Icon)`
    cursor: pointer;
`;

interface Props {
    label: string;
    required?: boolean;
    tooltip?: React.ReactNode;
    labelHelper?: React.ReactNode;
    className?: string;
}

export function FieldLabel({ label, required, tooltip, labelHelper, className }: Props) {
    return (
        <LabelContainer className={className}>
            <Text size="sm" weight="bold" color="text">
                {label}
            </Text>
            {required && (
                <Text type="span" color="textError">
                    *
                </Text>
            )}
            {tooltip && (
                <Tooltip title={tooltip}>
                    <TooltipIcon icon={Question} size="sm" weight="regular" color="icon" />
                </Tooltip>
            )}
            {labelHelper}
        </LabelContainer>
    );
}
