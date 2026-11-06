import React from 'react';
import styled from 'styled-components';

import { Skeleton } from '@components/components/Skeleton';

const LAST_ROW_WIDTH = '61%';

const Wrapper = styled.div`
    display: flex;
    flex-direction: column;
    justify-content: center;
    height: 100%;
    width: 100%;

    padding: 3.5px 0 0 0;
`;

// Row heights and spacing mirror the lineage card's name / context path / details lines.
const Row = styled.div<{ $index: number }>`
    display: flex;
    margin-top: ${({ $index }) => {
        if ($index === 0) return 0;
        return $index === 1 ? 8 : 5;
    }}px;
`;

interface Props {
    numRows?: number;
    className?: string;
}

export default function MultiLineSkeleton({ numRows = 2, className }: Props) {
    return (
        <Wrapper className={className} aria-busy="true">
            {Array.from({ length: numRows }, (_, index) => (
                // eslint-disable-next-line react/no-array-index-key -- rows are static placeholders
                <Row key={index} $index={index}>
                    <Skeleton.Input
                        active
                        height={index === 1 ? 14 : 12}
                        width={index === numRows - 1 ? LAST_ROW_WIDTH : '100%'}
                    />
                </Row>
            ))}
        </Wrapper>
    );
}
