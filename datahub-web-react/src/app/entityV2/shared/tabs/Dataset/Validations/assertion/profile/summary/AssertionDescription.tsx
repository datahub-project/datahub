import { Text } from '@components';
import React from 'react';
import styled from 'styled-components';

import { useBuildAssertionDescriptionLabels } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/summary/utils';

import { Assertion } from '@types';

// size 'inherit' keeps the surrounding font-size, as antd Typography.Text did
const InlineText = styled(Text).attrs({ type: 'span', color: 'text', size: 'inherit' })`
    word-break: break-word;
`;

type Props = {
    assertion: Assertion;
    options?: {
        noSecondarySpacing?: boolean;
        showColumnTag?: boolean;
        hideSecondaryLabel?: boolean;
    };
};

// Component useful for rendering descriptions of assertions.
export const AssertionDescription = ({ assertion, options }: Props) => {
    const assertionInfo = assertion.info;
    const { primaryLabel, secondaryLabel } = useBuildAssertionDescriptionLabels(assertionInfo, {
        showColumnTag: options?.showColumnTag,
    });

    return (
        <>
            {primaryLabel}
            <div>
                {!options?.hideSecondaryLabel && (
                    <InlineText style={{ marginLeft: options?.noSecondarySpacing ? 0 : 0 }}>
                        {secondaryLabel}
                    </InlineText>
                )}
            </div>
        </>
    );
};
