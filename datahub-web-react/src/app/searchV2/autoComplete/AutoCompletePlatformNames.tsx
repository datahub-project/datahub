import { Text } from '@components';
import React from 'react';
import styled from 'styled-components';

const PLATFORM_JOIN_SEPARATOR = ' & ';

const PlatformText = styled(Text)`
    white-space: nowrap;
`;

type Props = {
    platforms: Array<string>;
};

const AutoCompletePlatformNames = ({ platforms }: Props) => {
    return (
        <PlatformText type="span" size="sm" weight="medium" color="textSecondary">
            {platforms.join(PLATFORM_JOIN_SEPARATOR)}
        </PlatformText>
    );
};

export default AutoCompletePlatformNames;
