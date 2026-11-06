import { Text } from '@components';
import React from 'react';
import styled from 'styled-components';

const EmptyContentMessage = styled(Text).attrs({ type: 'span', size: 'sm', weight: 'normal', color: 'textTertiary' })``;

type Props = {
    message: string;
};

const EmptySectionText = ({ message }: Props) => {
    // eslint-disable-next-line i18next/no-literal-string -- trailing punctuation appended uniformly to all empty-state messages
    return <EmptyContentMessage>{message}.</EmptyContentMessage>;
};

export default EmptySectionText;
