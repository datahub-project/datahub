import { Skeleton } from 'antd';
import React from 'react';
import styled from 'styled-components';

const Container = styled.div`
    display: flex;
    flex-direction: column;
    justify-content: start;
    gap: 8px;
    margin-left: 12px 0px 12px 0px;
`;

const CardSkeleton = styled(Skeleton.Input)`
    /* antd 6 puts className on the wrapper only; size the inner block too, as antd 5 did */
    &&&,
    &&& > .ant-skeleton-input {
        padding: 2px 12px 2px 0px;
        height: 20px;
        border-radius: 8px;
        width: 100%;
    }
`;

export const AssertionSummaryLoading = () => {
    return (
        <Container>
            <CardSkeleton active size="large" />
            <CardSkeleton active size="large" />
            <CardSkeleton active size="large" />
        </Container>
    );
};
