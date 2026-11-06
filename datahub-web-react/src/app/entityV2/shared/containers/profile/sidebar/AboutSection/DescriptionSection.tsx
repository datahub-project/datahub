import { Text } from '@components';
import React from 'react';
import styled from 'styled-components/macro';

import CompactMarkdownViewer from '@app/entityV2/shared/tabs/Documentation/components/CompactMarkdownViewer';

const ContentWrapper = styled(Text).attrs({
    type: 'div',
    size: 'sm',
    weight: 'medium',
    color: 'textSecondary',
    lineHeight: 'sm',
})`
    white-space: break-spaces;
    width: 100%;
`;

interface Props {
    description: string;
    isExpandable?: boolean;
    lineLimit?: number;
}

export default function DescriptionSection({ description, isExpandable, lineLimit }: Props) {
    return (
        <ContentWrapper>
            <CompactMarkdownViewer lineLimit={isExpandable ? lineLimit : null} content={description} />
        </ContentWrapper>
    );
}
