import { Popover, Text } from '@components';
import React from 'react';
import styled from 'styled-components';

import { toLocalDateTimeString, toRelativeTimeString } from '@src/app/sharedV2/time/timeUtils';

const PopoverContent = styled(Text).attrs({ type: 'div', size: 'sm', color: 'textSecondary' })``;

const Title = styled(Text).attrs({ type: 'div', size: 'sm', weight: 'semiBold', color: 'textSecondary' })`
    border-bottom: none;
`;

const InfoItemContent = styled.div`
    padding-top: 8px;
    width: 100px;
    overflow-wrap: break-word;
`;

const popoverStyles = {
    overlayInnerStyle: {
        borderRadius: '10px',
    },
    overlayStyle: {
        margin: '5px',
    },
};

interface TimestampProps {
    timestamp?: number;
    title: string;
    showPopover?: boolean;
}

export const TimestampPopover: React.FC<TimestampProps> = ({ timestamp, title, showPopover = true }) => {
    if (!timestamp) {
        return <InfoItemContent>-</InfoItemContent>;
    }

    const relativeTime = toRelativeTimeString(timestamp);
    const absoluteTime = toLocalDateTimeString(timestamp);

    if (!showPopover) {
        return <InfoItemContent>{relativeTime}</InfoItemContent>;
    }

    return (
        <Popover
            content={<PopoverContent>{absoluteTime}</PopoverContent>}
            title={<Title>{title}</Title>}
            trigger="hover"
            overlayInnerStyle={popoverStyles.overlayInnerStyle}
            overlayStyle={popoverStyles.overlayStyle}
        >
            <InfoItemContent>{relativeTime}</InfoItemContent>
        </Popover>
    );
};
