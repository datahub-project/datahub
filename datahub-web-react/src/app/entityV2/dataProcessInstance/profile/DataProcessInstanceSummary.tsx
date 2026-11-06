import { EmptyState, Heading, Pill, Table } from '@components';
import capitalize from 'lodash/capitalize';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import type { Column } from '@components/components/Table/types';

import { useBaseEntity } from '@app/entityV2/shared/EntityContext';
import { InfoItem } from '@app/entityV2/shared/components/styled/InfoItem';
import { TimestampPopover } from '@app/sharedV2/TimestampPopover';
import { formatDetailedDuration } from '@src/app/sharedV2/time/timeUtils';

import { GetDataProcessInstanceQuery } from '@graphql/dataProcessInstance.generated';
import { DataProcessInstanceRunResultType, MlHyperParam, MlMetric } from '@types';

const TabContent = styled.div`
    padding: 16px;
`;

const VerticalStack = styled.div`
    display: flex;
    flex-direction: column;
    gap: 24px;
    width: 100%;
`;

// alchemy table cells don't wrap by default; metric and param values can be long.
const WrappingCell = styled.div`
    white-space: normal;
    word-break: break-word;
`;

const InfoItemContainer = styled.div<{ justifyContent }>`
    display: flex;
    position: relative;
    justify-content: ${(props) => props.justifyContent};
    padding: 0px 2px;
`;

const InfoItemContent = styled.div`
    padding-top: 8px;
    width: 100px;
    overflow-wrap: break-word;
`;

export default function DataProcessInstanceSummary() {
    const { t } = useTranslation('entity.types');
    const { t: tl } = useTranslation('common.labels');
    const { t: ta } = useTranslation('alchemy');
    const baseEntity = useBaseEntity<GetDataProcessInstanceQuery>();
    const dpi = baseEntity?.dataProcessInstance;

    const metricsColumns: Column<MlMetric>[] = [
        {
            title: tl('name'),
            key: 'name',
            width: '450px',
            render: ({ name }) => <span data-testid={`mlmodel-metric-row-${name}`}>{name}</span>,
        },
        {
            title: tl('value'),
            key: 'value',
            render: (record) => <WrappingCell>{record.value}</WrappingCell>,
        },
    ];

    const hyperparamsColumns: Column<MlHyperParam>[] = [
        {
            title: tl('name'),
            key: 'name',
            width: '450px',
            render: ({ name }) => <span data-testid={`mlmodel-hyperparam-row-${name}`}>{name}</span>,
        },
        {
            title: tl('value'),
            key: 'value',
            render: (record) => <WrappingCell>{record.value}</WrappingCell>,
        },
    ];

    const formatStatus = (state) => {
        if (!state || state.length === 0) return '-';
        const result = state[0]?.result?.resultType;
        const statusColor = result === DataProcessInstanceRunResultType.Success ? 'green' : 'red';
        return <Pill label={capitalize(result)} color={statusColor} clickable={false} />;
    };

    const formatDuration = (state) => {
        if (!state || state.length === 0) return '-';
        return formatDetailedDuration(state[0]?.durationMillis);
    };

    return (
        <TabContent>
            <VerticalStack>
                <Heading type="h3" size="4xl" weight="semiBold">
                    {tl('details')}
                </Heading>
                <InfoItemContainer justifyContent="left">
                    <InfoItem title={tl('createdAt')}>
                        <TimestampPopover timestamp={dpi?.properties?.created?.time} title={tl('createdAt')} />
                    </InfoItem>
                    <InfoItem title={tl('status')}>
                        <InfoItemContent>{formatStatus(dpi?.state)}</InfoItemContent>
                    </InfoItem>
                    <InfoItem title={t('shared.durationColumn')}>
                        <InfoItemContent>{formatDuration(dpi?.state)}</InfoItemContent>
                    </InfoItem>
                    <InfoItem title={t('shared.runIdColumn')}>
                        <InfoItemContent>{dpi?.mlTrainingRunProperties?.id}</InfoItemContent>
                    </InfoItem>
                    <InfoItem title={t('shared.createdBy')}>
                        <InfoItemContent>{dpi?.properties?.created?.actor}</InfoItemContent>
                    </InfoItem>
                </InfoItemContainer>
                <InfoItemContainer justifyContent="left">
                    <InfoItem title={t('dataProcessInstance.artifactsLocation')}>
                        <InfoItemContent>{dpi?.mlTrainingRunProperties?.outputUrls}</InfoItemContent>
                    </InfoItem>
                </InfoItemContainer>
                <Heading type="h3" size="4xl" weight="semiBold">
                    {t('dataProcessInstance.trainingMetrics')}
                </Heading>
                <div data-testid="mlmodel-training-metrics-table">
                    <Table<MlMetric>
                        columns={metricsColumns}
                        data={(dpi?.mlTrainingRunProperties?.trainingMetrics as MlMetric[] | undefined) ?? []}
                        emptyState={<EmptyState title={ta('noData')} size="sm" />}
                        isScrollable
                    />
                </div>
                <Heading type="h3" size="4xl" weight="semiBold">
                    {t('dataProcessInstance.hyperParameters')}
                </Heading>
                <div data-testid="mlmodel-hyperparams-table">
                    <Table<MlHyperParam>
                        columns={hyperparamsColumns}
                        data={(dpi?.mlTrainingRunProperties?.hyperParams as MlHyperParam[] | undefined) ?? []}
                        emptyState={<EmptyState title={ta('noData')} size="sm" />}
                        isScrollable
                    />
                </div>
            </VerticalStack>
        </TabContent>
    );
}
