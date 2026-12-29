import { Skeleton } from 'antd';
import React from 'react';
import styled from 'styled-components';

const Header = styled.div`
    width: 100%;
    padding-left: 40px;
    padding-top: 20px;
    padding-bottom: 20px;
    padding-right: 40px;
    display: flex;
    align-items: center;
    border-bottom: 1px solid ${(props) => props.theme.colors.border};
`;

const Body = styled.div``;

const HeaderSkeleton = styled(Skeleton.Input)`
    /* antd 6 puts className on the wrapper only; size the inner block too, as antd 5 did */
    &&&,
    &&& > .ant-skeleton-input {
        padding: 0px 12px 12px 0px;
        height: 60px;
        border-radius: 8px;
        width: 540px;
    }
`;

const CardWrapper = styled.div`
    padding: 20px 40px;
`;

const CardSkeleton = styled(Skeleton.Input)`
    /* antd 6 puts className on the wrapper only; size the inner block too, as antd 5 did */
    &&&,
    &&& > .ant-skeleton-input {
        padding: 0px 12px 12px 0px;
        height: 60px;
        border-radius: 8px;
        width: 100%;
    }
`;

export const TableLoadingSkeleton = () => {
    return (
        <>
            <Header>
                <HeaderSkeleton active size="large" />
            </Header>
            <Body>
                <CardWrapper>
                    <CardSkeleton active size="large" />
                </CardWrapper>
                <CardWrapper>
                    <CardSkeleton active size="large" />
                </CardWrapper>
                <CardWrapper>
                    <CardSkeleton active size="large" />
                </CardWrapper>
            </Body>
        </>
    );
};
