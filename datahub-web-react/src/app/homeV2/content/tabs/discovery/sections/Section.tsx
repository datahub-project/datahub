import { Button, Heading, Tooltip } from '@components';
import React from 'react';
import styled from 'styled-components/macro';

const Header = styled.div`
    display: flex;
    justify-content: space-between;
    align-items: center;
`;

const Title = styled(Heading)`
    margin: 0 0 8px 0;
`;

const Content = styled.div`
    margin-bottom: 20px;
    position: relative;
    &:hover {
        .hover-btn {
            display: flex;
        }
    }
`;

type Props = {
    title: string;
    tip?: string;
    children: React.ReactNode;
    actionText?: string;
    onClickAction?: () => void;
};

export const Section = ({ title, tip, actionText, onClickAction, children }: Props) => {
    return (
        <>
            <Header>
                <Tooltip title={tip}>
                    <Title type="h3" size="xl" weight="semiBold">
                        {title}
                    </Title>
                </Tooltip>
                {actionText && (
                    <Button variant="link" color="gray" size="sm" onClick={onClickAction}>
                        {actionText}
                    </Button>
                )}
            </Header>
            <Content>{children}</Content>
        </>
    );
};
