import { Pill } from '@components';
import React from 'react';

import { PillProps } from '@components/components/Pills/types';

interface Props {
    isLatest?: boolean;
}

export function VersionPill(props: Props & PillProps) {
    return (
        <Pill
            variant="version"
            clickable={false}
            color={props.isLatest ? 'white' : undefined}
            dataTestId="version-pill"
            {...props}
        />
    );
}
