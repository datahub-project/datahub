import { Pill, Popover, Text } from '@components';
import capitalize from 'lodash/capitalize';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import {
    formatDetailedDuration,
    formatDuration,
    toLocalDateTimeString,
    toRelativeTimeString,
} from '@app/sharedV2/time/timeUtils';

import { DataProcessInstanceRunResultType, DataProcessRunEvent } from '@types';

const StatContainer = styled.div`
    display: flex;
    margin-top: 20px;
    height: 20px;
    color: ${(props) => props.theme.colors.textSecondary};
    width: 130px;
    justify-content: center;
`;

const POPOVER_OVERLAY_STYLE = {
    margin: '5px',
};

export default function DataProcessInstanceInfo(lastRunEvent: DataProcessRunEvent) {
    const { t } = useTranslation('entity.preview');
    const statusPillColor =
        lastRunEvent.result?.resultType === DataProcessInstanceRunResultType.Success ? 'green' : 'red';
    const startTime = lastRunEvent.timestampMillis ?? 0;
    const duration = lastRunEvent.durationMillis;
    const status = lastRunEvent.result?.resultType;

    return (
        <>
            {!!startTime && (
                <Popover
                    content={
                        <Text size="sm" color="textSecondary">
                            {toLocalDateTimeString(startTime)}
                        </Text>
                    }
                    title={
                        <Text size="sm" weight="semiBold" color="textSecondary">
                            {t('dataProcessInstance.startTimeTitle')}
                        </Text>
                    }
                    trigger="hover"
                    overlayStyle={POPOVER_OVERLAY_STYLE}
                >
                    <StatContainer>{toRelativeTimeString(startTime)}</StatContainer>
                </Popover>
            )}
            {!!duration && (
                <Popover
                    content={
                        <Text size="sm" color="textSecondary">
                            {formatDetailedDuration(duration)}
                        </Text>
                    }
                    title={
                        <Text size="sm" weight="semiBold" color="textSecondary">
                            {t('dataProcessInstance.durationTitle')}
                        </Text>
                    }
                    trigger="hover"
                    overlayStyle={POPOVER_OVERLAY_STYLE}
                >
                    <StatContainer>{formatDuration(duration)}</StatContainer>
                </Popover>
            )}
            {!!status && (
                <>
                    <StatContainer>
                        <Pill label={capitalize(status)} color={statusPillColor} clickable={false} />
                    </StatContainer>
                </>
            )}
        </>
    );
}
