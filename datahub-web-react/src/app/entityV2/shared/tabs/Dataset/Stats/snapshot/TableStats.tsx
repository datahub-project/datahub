import { Heading, Text, Tooltip } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { InfoItem } from '@app/entityV2/shared/components/styled/InfoItem';
import { formatNumberWithoutAbbreviation } from '@app/sharedV2/formatNumber';
import { OwnerAvatarGroup } from '@app/sharedV2/owners/OwnerAvatarGroup';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { countFormatter } from '@utils/formatter/index';

import { CorpUser, Maybe, PartitionSpec, PartitionType, UserUsageCounts } from '@types';

type Props = {
    rowCount?: number;
    columnCount?: number;
    queryCount?: number;
    users?: Array<Maybe<UserUsageCounts>>;
    lastUpdatedTime?: string;
    lastReportedTime?: string;
    partitionSpec?: Maybe<PartitionSpec>;
};

const StatSection = styled.div`
    border-bottom: 1px solid ${(props) => props.theme.colors.border};
    padding: 16px 20px;
`;

const SectionTitle = styled(Heading)`
    margin-bottom: 8px;
    word-break: break-word;
`;

const StatValue = styled(Text)`
    word-break: break-word;
`;

const StatContainer = styled.div<{ justifyContent }>`
    display: flex;
    position: relative;
    z-index: 1;
    justify-content: ${(props) => props.justifyContent};
    padding: 12px 2px;
`;

export default function TableStats({
    rowCount,
    columnCount,
    queryCount,
    users,
    lastUpdatedTime,
    lastReportedTime,
    partitionSpec,
}: Props) {
    const { t } = useTranslation('entity.profile.stats');
    const { t: tl } = useTranslation('common.labels');
    const entityRegistry = useEntityRegistry();
    // If there are less than 4 items, simply stack the stat views.
    const justifyContent = !queryCount && !users ? 'default' : 'space-between';
    const lastReportedTimeString = lastReportedTime || t('tableStats.unknown');
    if (
        !rowCount &&
        !columnCount &&
        !queryCount &&
        !(users && users.length > 0) &&
        !lastUpdatedTime &&
        !lastReportedTime
    ) {
        return null;
    }
    const sortedUsers = users?.slice().sort((a, b) => (b?.count || 0) - (a?.count || 0));

    // we assume if no partition spec is provided, it's a full table
    const isPartitioned = partitionSpec && partitionSpec.type !== PartitionType.FullTable;

    return (
        <StatSection>
            <SectionTitle type="h5" size="lg" weight="semiBold">
                {t(isPartitioned ? 'tableStats.partitionStatsForPartition' : 'tableStats.tableStatsTitle', {
                    partition: partitionSpec?.partition,
                })}
            </SectionTitle>
            <StatContainer justifyContent={justifyContent}>
                {rowCount && (
                    <InfoItem title={tl('rows')}>
                        <Tooltip title={formatNumberWithoutAbbreviation(rowCount)} placement="right">
                            <StatValue
                                type="span"
                                size="4xl"
                                weight="semiBold"
                                color="text"
                                data-testid="table-stats-rowcount"
                            >
                                {countFormatter(rowCount)}
                            </StatValue>
                        </Tooltip>
                    </InfoItem>
                )}
                {columnCount && (
                    <InfoItem title={tl('columns')}>
                        <StatValue type="span" size="4xl" weight="semiBold" color="text">
                            {columnCount}
                        </StatValue>
                    </InfoItem>
                )}
                {queryCount && (
                    <InfoItem title={t('tableStats.monthlyQueriesLabel')}>
                        <StatValue type="span" size="4xl" weight="semiBold" color="text">
                            {queryCount}
                        </StatValue>
                    </InfoItem>
                )}
                {sortedUsers && sortedUsers.length > 0 && (
                    <InfoItem title={t('tableStats.topUsersLabel')} width="inherit">
                        <div style={{ paddingTop: 8 }}>
                            <OwnerAvatarGroup
                                owners={sortedUsers
                                    .filter((user) => user && user?.user !== undefined && user?.user !== null)
                                    .map((user) => ({ owner: user?.user as CorpUser }))}
                                entityRegistry={entityRegistry}
                            />
                        </div>
                    </InfoItem>
                )}
                {lastUpdatedTime && (
                    <InfoItem title={t('tableStats.lastUpdatedLabel')} width="220px">
                        <Tooltip title={t('tableStats.lastReportedAt', { time: lastReportedTimeString })}>
                            <StatValue type="span" size="lg" weight="semiBold" color="text">
                                {lastUpdatedTime}
                            </StatValue>
                        </Tooltip>
                    </InfoItem>
                )}
            </StatContainer>
        </StatSection>
    );
}
