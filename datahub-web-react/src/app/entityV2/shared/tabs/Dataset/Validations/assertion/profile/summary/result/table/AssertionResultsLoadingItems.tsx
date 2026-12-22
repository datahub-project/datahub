import { Skeleton } from 'antd';
import type { TimelineItemProps } from 'antd';
import React from 'react';
import styled from 'styled-components';

import { getResultDotIcon } from '@app/entityV2/shared/tabs/Dataset/Validations/assertionUtils';

import { AssertionResultType } from '@types';

const ItemSkeleton = styled(Skeleton.Input)`
    &&& {
        width: 100%;
        border-radius: 4px;
        background-color: ${(props) => props.theme.colors.bgSurface};
    }
`;

export function getLoadingTimelineItems(): TimelineItemProps[] {
    return [0, 1, 2].map((index) => ({
        key: index,
        icon: <div style={{ opacity: 0.3 }}>{getResultDotIcon(AssertionResultType.Success)}</div>,
        content: <ItemSkeleton active />,
    }));
}
