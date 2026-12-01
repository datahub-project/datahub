import { Text } from '@components';
import React from 'react';
import styled from 'styled-components';

const Title = styled(Text)`
    margin-bottom: 18px;
    display: flex;
    align-items: center;
`;

type Props = {
    title?: string;
    children: React.ReactNode;
};

export const AssertionSummarySection = ({ title, children }: Props) => {
    return (
        <>
            {title ? (
                <Title type="div" size="lg" weight="semiBold" color="text">
                    {title}
                </Title>
            ) : null}
            {children}
        </>
    );
};
