import { Pill } from '@components';
import React from 'react';
import styled from 'styled-components';

import { PillProps } from '@components/components/Pills/types';

import { VersionLabelProperties, getVersionLabel } from '@app/entityV2/shared/versioning/utils';

import { Maybe } from '@types';

const StyledPill = styled(Pill)`
    font-weight: 600;
    line-height: 1.4;
`;

interface Props {
    versionProperties?: Maybe<VersionLabelProperties>;
}

export function VersionPill({ versionProperties, ...props }: Props & Omit<PillProps, 'label'>) {
    const styleProps: Partial<PillProps> = versionProperties?.isHead
        ? { variant: 'filled', color: 'green' }
        : { variant: 'version', color: versionProperties?.isLatest ? 'white' : undefined };
    return (
        <StyledPill
            {...styleProps}
            // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) programmatic placeholder token, not natural-language UI
            label={getVersionLabel(versionProperties) || '<unlabeled>'}
            clickable={false}
            dataTestId="version-pill"
            {...props}
        />
    );
}
