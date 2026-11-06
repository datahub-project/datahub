import { EmptyState } from '@components';
import React from 'react';
import styled from 'styled-components';

import { EMPTY_MESSAGES } from '@app/entityV2/shared/constants';

import NoDocs from '@images/no-docs.svg';

const Container = styled.div`
    padding: 40px;
    display: flex;
    flex-direction: column;
    align-items: center;
`;

const EmptyDescription = styled.div`
    max-width: 70ch;
`;

const EmptyImage = styled.img`
    height: 86px;
`;

const Footer = styled.div`
    display: flex;
    align-items: center;
    gap: 16px;
    justify-content: center;
`;

type Props = {
    tab: string;
    hideImage?: boolean;
    children?: React.ReactNode;
};

export const EmptyTab = ({ tab, hideImage, children }: Props) => {
    return (
        <Container>
            <EmptyDescription data-testid="empty-tab-description">
                <EmptyState
                    title={EMPTY_MESSAGES[tab]?.title ?? ''}
                    description={EMPTY_MESSAGES[tab]?.description}
                    image={hideImage ? undefined : <EmptyImage src={NoDocs} alt="" />}
                />
            </EmptyDescription>
            {children && <Footer>{children}</Footer>}
        </Container>
    );
};
