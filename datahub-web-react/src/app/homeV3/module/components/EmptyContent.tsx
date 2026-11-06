import { EmptyState } from '@components';
import { ArrowRight } from '@phosphor-icons/react/dist/csr/ArrowRight';
import React from 'react';
import styled from 'styled-components';

interface Props {
    icon: React.ComponentType<any>;
    title: string;
    description: string;
    linkText?: string;
    linkIcon?: React.ComponentType<any>;
    onLinkClick?: () => void;
    dataTestId?: string;
}

const Container = styled.div`
    height: 100%;
    display: flex;
    flex-direction: column;
    justify-content: center;
    align-items: center;
`;

export default function EmptyContent({ icon, title, description, linkText, linkIcon, onLinkClick, dataTestId }: Props) {
    return (
        <Container data-testid={dataTestId}>
            <EmptyState
                size="sm"
                icon={icon}
                title={title}
                description={description}
                action={
                    linkText && onLinkClick
                        ? {
                              label: linkText,
                              onClick: onLinkClick,
                              variant: 'text',
                              icon: { icon: linkIcon ?? ArrowRight },
                              iconPosition: 'right',
                          }
                        : undefined
                }
            />
        </Container>
    );
}
