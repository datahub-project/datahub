import { Button, Text } from '@components';
import { ArrowRight } from '@phosphor-icons/react/dist/csr/ArrowRight';
import React from 'react';
import styled from 'styled-components';

import { getAssertionsSummary } from '@app/entityV2/shared/tabs/Dataset/Validations/acrylUtils';
import {
    StyledCheckOutlined,
    StyledCloseOutlined,
    StyledExclamationOutlined,
} from '@app/entityV2/shared/tabs/Dataset/Validations/shared/styledComponents';

import { Assertion } from '@types';

const Container = styled.div`
    display: flex;
    align-items: center;
    justify-content: space-between;
`;

const StatusContainer = styled.div`
    display: flex;
    align-items: center;
`;

const StatusText = styled(Text)`
    margin-left: 4px;
`;

type Props = {
    assertions: Assertion[];
    passingText: string;
    failingText: string;
    errorText: string;
    actionText?: string;
    showAction?: boolean;
};

export const DataContractSummaryFooter = ({
    assertions,
    actionText,
    passingText,
    errorText,
    failingText,
    showAction = true,
}: Props) => {
    const summary = getAssertionsSummary(assertions);
    const isFailing = summary.failing > 0;
    const isPassing = summary.passing && summary.passing === summary.total;
    const isErroring = summary.erroring > 0;
    return (
        <Container>
            <StatusContainer>
                {(isFailing && <StyledCloseOutlined />) || undefined}
                {(isPassing && <StyledCheckOutlined />) || undefined}
                {(isErroring && !isFailing && <StyledExclamationOutlined />) || undefined}
                <StatusText type="div" color="textTertiary">
                    {(isFailing && failingText) || undefined}
                    {(isPassing && passingText) || undefined}
                    {(isErroring && errorText) || undefined}
                </StatusText>
            </StatusContainer>
            {showAction && (
                <Button variant="text" color="blue" icon={{ icon: ArrowRight, size: 'xs' }} iconPosition="right">
                    {actionText}
                </Button>
            )}
        </Container>
    );
};
