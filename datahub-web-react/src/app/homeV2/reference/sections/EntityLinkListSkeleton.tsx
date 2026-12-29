import { Col, Row, Skeleton } from 'antd';
import React from 'react';
import styled from 'styled-components';

const SkeletonContainer = styled(Row)`
    && {
        margin-bottom: 20px;
        border-bottom: 1px solid ${(props) => props.theme.colors.border};
        .ant-skeleton-button-sm {
            height: 16px;
        }
        .ant-skeleton-avatar-circle {
            height: 16px;
            width: 16px;
        }
    }
`;
const SkeletonCol = styled(Col)`
    margin-bottom: 20px;
    width: 100%;
    display: flex;
    align-items: center;
    gap: 1rem;
`;

const SkeletonButton = styled(Skeleton.Button)<{ width?: string }>`
    /* antd 6 puts className on the wrapper only; size the inner block too, as antd 5 did */
    &&&,
    &&& > .ant-skeleton-button {
        width: ${(props) => props.width && props.width};
    }
`;

export const EntityLinkListSkeleton = () => {
    return (
        <SkeletonContainer>
            <SkeletonCol>
                <SkeletonButton active size="small" shape="square" width="10rem" />
                <Skeleton.Avatar active size="small" shape="circle" />
            </SkeletonCol>

            <SkeletonCol>
                <Skeleton.Avatar active size="small" shape="square" />
                <SkeletonButton active size="small" shape="square" block width="12rem" />
            </SkeletonCol>
            <SkeletonCol>
                <Skeleton.Avatar active size="small" shape="square" />
                <SkeletonButton active size="small" shape="square" block width="5rem" />
            </SkeletonCol>
        </SkeletonContainer>
    );
};
