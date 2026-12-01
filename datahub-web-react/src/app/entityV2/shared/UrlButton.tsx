import { Link } from '@components';
import { ArrowRight } from '@phosphor-icons/react/dist/csr/ArrowRight';
import React, { ReactNode } from 'react';
import styled from 'styled-components/macro';

const StyledLink = styled(Link)`
    display: inline-flex;
    align-items: center;
    gap: 4px;
    padding: 4px 12px 0 12px;
`;

interface Props {
    href: string;
    children: ReactNode;
    onClick?: () => void;
}

const NOOP = () => {};

export default function UrlButton({ href, children, onClick = NOOP }: Props) {
    return (
        <span>
            <StyledLink href={href} target="_blank" rel="noreferrer noopener" onClick={onClick}>
                {children} <ArrowRight style={{ fontSize: 12 }} />
            </StyledLink>
        </span>
    );
}
