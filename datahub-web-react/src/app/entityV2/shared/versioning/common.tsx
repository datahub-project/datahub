import { Pill } from '@components';
import React from 'react';
import styled from 'styled-components';

import { PillProps } from '@components/components/Pills/types';

const StyledPill = styled(Pill)`
    font-weight: 600;
    line-height: 1.4;
`;

interface Props {
    isLatest?: boolean;
    isHead?: boolean | null;
}

export function VersionPill({ isLatest, isHead, ...props }: Props & PillProps) {
    const colorProps: Partial<PillProps> = isHead
        ? { variant: 'filled', color: 'green' }
        : { variant: 'version', color: isLatest ? 'white' : undefined };
    return <StyledPill {...colorProps} clickable={false} dataTestId="version-pill" {...props} />;
}
