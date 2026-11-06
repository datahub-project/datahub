import { Skeleton } from '@components';
import * as React from 'react';
import styled from 'styled-components';

const Row = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
`;

export default function ContentSectionLoading() {
    return (
        <Row>
            <Skeleton.Input width={60} height={60} />
            <Skeleton.Input width={60} height={60} />
            <Skeleton.Input width={60} height={60} />
            <Skeleton.Input width={60} height={60} />
        </Row>
    );
}
