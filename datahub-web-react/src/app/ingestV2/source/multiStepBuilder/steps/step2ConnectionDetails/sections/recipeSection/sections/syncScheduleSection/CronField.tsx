import { Input, Switch, Text } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { CronBuilder } from '@components/components/CronBuilder';

import { DAILY_MIDNIGHT_CRON_INTERVAL } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/sections/syncScheduleSection/constants';

const CronText = styled.div`
    margin-top: 8px;
    display: flex;
    flex-direction: column;
    gap: 8px;
`;

const CronInput = styled(Input)`
    max-width: 200px;
`;

const Schedule = styled.div`
    display: flex;
    align-items: center;
    justify-content: start;
`;

const AdvancedSchedule = styled.div`
    margin-left: 20px;
`;

const ScheduleContainer = styled.div`
    .cron-builder {
        color: ${(props) => props.theme.colors.textTertiary};
        font-size: 14px;
        display: flex;
        gap: 8px;
    }
    .cron-builder-select {
        color: ${(props) => props.theme.colors.textSecondary};
        font-size: 14px;
        border-radius: 8px;
    }

    /* antd 5 drew the period value at its own 12px; antd 6's value inherits the 14px above,
       which also makes the select taller than the minute selects beside it */
    .cron-builder-select.ant-select-single .ant-select-content {
        font-size: 12px;
    }

    .cron-builder-field {
        margin-bottom: 0;
    }
`;

const CronFormat = styled.div`
    background-color: ${(props) => props.theme.colors.bgCode};
    border-radius: 4px;
    padding: 3px 6px;
    width: fit-content;
`;

interface Props {
    scheduleCronInterval: string;
    setScheduleCronInterval: (interval: string) => void;
    cronAsText: {
        text: string | undefined;
        error: boolean;
    };
}

export default function CronField({ scheduleCronInterval, setScheduleCronInterval, cronAsText }: Props) {
    const { t } = useTranslation('ingestion.sourceBuilder');
    const [advancedCronCheck, setAdvancedCronCheck] = useState(false);

    return (
        <ScheduleContainer>
            <Schedule>
                {advancedCronCheck ? (
                    <CronInput
                        placeholder={DAILY_MIDNIGHT_CRON_INTERVAL}
                        autoFocus
                        value={scheduleCronInterval}
                        onChange={(e) => setScheduleCronInterval(e.target.value)}
                        label=""
                    />
                ) : (
                    <CronBuilder
                        value={scheduleCronInterval}
                        setValue={setScheduleCronInterval}
                        clearButton={false}
                        className="cron-builder"
                        leadingZero
                    />
                )}
                <AdvancedSchedule>
                    <Switch
                        label={t('multiStep.schedule.viewAdvancedSettings')}
                        checked={advancedCronCheck}
                        onChange={(e) => setAdvancedCronCheck(e.target.checked)}
                        labelPosition="right"
                    />
                </AdvancedSchedule>
            </Schedule>
            <CronText>
                {cronAsText.error && (
                    <Text color="textError" size="sm">
                        {t('multiStep.schedule.invalidCron')}
                    </Text>
                )}
                {!cronAsText.text && (
                    <CronFormat>
                        <Text size="sm">{t('multiStep.schedule.cronFormat')}</Text>
                    </CronFormat>
                )}
                {cronAsText.text && (
                    <Text color="textSecondary" size="sm">
                        {cronAsText.text}
                    </Text>
                )}
            </CronText>
        </ScheduleContainer>
    );
}
