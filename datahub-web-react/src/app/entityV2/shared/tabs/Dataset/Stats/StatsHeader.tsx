import { Button, Text } from '@components';
import { ChartLine } from '@phosphor-icons/react/dist/csr/ChartLine';
import { Clock } from '@phosphor-icons/react/dist/csr/Clock';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import TabToolbar from '@app/entityV2/shared/components/styled/TabToolbar';
import LookbackWindowSelect from '@app/entityV2/shared/tabs/Dataset/Stats/historical/LookbackWindowSelect';
import { LookbackWindow } from '@app/entityV2/shared/tabs/Dataset/Stats/lookbackWindows';
import { ViewType } from '@app/entityV2/shared/tabs/Dataset/Stats/viewType';

const StatsHeaderContainer = styled.div`
    display: flex;
    justify-content: flex-end;
    padding: 0;
    margin: 0;
`;

type Props = {
    viewType: ViewType;
    setViewType: (type: ViewType) => void;
    reportedAt: string;
    lookbackWindow: LookbackWindow;
    setLookbackWindow: (window: LookbackWindow) => void;
};

export default function StatsHeader({ viewType, setViewType, reportedAt, lookbackWindow, setLookbackWindow }: Props) {
    const { t } = useTranslation('entity.profile.stats');
    const latestButton = (
        <Button
            variant="text"
            color={viewType === ViewType.LATEST ? 'blue' : 'gray'}
            icon={{ icon: ChartLine }}
            onClick={() => setViewType(ViewType.LATEST)}
        >
            {t('statsHeader.latestButton')}
        </Button>
    );

    const historicalButton = (
        <Button
            variant="text"
            color={viewType === ViewType.HISTORICAL ? 'blue' : 'gray'}
            icon={{ icon: Clock }}
            onClick={() => setViewType(ViewType.HISTORICAL)}
        >
            {t('statsHeader.historicalButton')}
        </Button>
    );

    const actionView =
        viewType === ViewType.HISTORICAL ? (
            <LookbackWindowSelect lookbackWindow={lookbackWindow} setLookbackWindow={setLookbackWindow} />
        ) : (
            <Text color="textTertiary">{reportedAt}</Text>
        );

    return (
        <TabToolbar>
            <StatsHeaderContainer>
                {latestButton}
                {historicalButton}
            </StatsHeaderContainer>
            {actionView}
        </TabToolbar>
    );
}
