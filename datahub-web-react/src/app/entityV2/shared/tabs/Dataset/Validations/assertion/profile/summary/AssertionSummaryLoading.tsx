import { Skeleton } from '@components';
import React from 'react';
import styled from 'styled-components';

const Container = styled.div`
    display: flex;
    flex-direction: column;
    justify-content: start;
    gap: 8px;
    margin-left: 12px 0px 12px 0px;
`;

export const AssertionSummaryLoading = () => {
    return (
        <Container>
            <Skeleton.Input height={20} block />
            <Skeleton.Input height={20} block />
            <Skeleton.Input height={20} block />
        </Container>
    );
};
