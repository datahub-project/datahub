import { Skeleton } from '@components';
import * as React from 'react';
import styled from 'styled-components';

const Container = styled.div`
    width: 100%;
    display: flex;
    flex-direction: column;
    gap: 20px;
    padding: 24px 0px 20px 40px;
    overflow: auto;
    flex: 1;
`;

export default function SearchResultsLoadingSection() {
    return (
        <Container>
            <Skeleton.Input active block height={120} width="98%" />
            <Skeleton.Input active block height={120} width="98%" />
            <Skeleton.Input active block height={120} width="98%" />
            <Skeleton.Input active block height={120} width="98%" />
            <Skeleton.Input active block height={120} width="98%" />
        </Container>
    );
}
