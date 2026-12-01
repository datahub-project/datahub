import { Badge, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import { MainSection, StyledTitle, SummaryHeader, VerticalDivider } from '@app/entityV2/chart/summary/styledComponents';
import { useBaseEntity, useEntityData } from '@app/entityV2/shared/EntityContext';
import { SummaryColumns } from '@app/entityV2/shared/summary/ListComponents';
import SummaryCreatedBySection from '@app/entityV2/shared/summary/SummaryCreatedBySection';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { HoverEntityTooltip } from '@app/recommendations/renderer/component/HoverEntityTooltip';
import Loading from '@app/sharedV2/Loading';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { GetDashboardQuery } from '@graphql/dashboard.generated';
import { useGetSearchResultsQuery } from '@graphql/search.generated';
import { Entity, EntityType } from '@types';

const CountWrapper = styled.span`
    margin-left: 8px;
`;

const EntityItem = styled(Text).attrs({ type: 'div', size: 'md', weight: 'medium', color: 'text' })`
    display: flex;
    align-items: center;
    padding: 6px 40px 6px 0;
    gap: 8px;
`;

const AssetSections = styled.div`
    display: flex;
`;

const EntitiesList = styled.div`
    display: flex;
    flex-direction: column;
    overflow: auto;
    max-height: 220px;
`;

export default function DashboardSummaryOverview() {
    const { t } = useTranslation('entity.types');
    const { loading } = useEntityData();
    const dashboard = useBaseEntity<GetDashboardQuery>()?.dashboard;
    const entityRegistry = useEntityRegistry();

    const charts = (dashboard?.charts?.relationships?.map((r) => r.entity) || []) as Entity[];

    const sources = charts
        .flatMap((chart: any) => chart?.upstream?.relationships?.map((r) => r.entity))
        .filter((e) => e.type === EntityType.Dataset)
        .map((dataSource) => dataSource.urn);

    const { data: dataSourcesData } = useGetSearchResultsQuery({
        variables: {
            input: {
                type: EntityType.Dataset,
                query: '',
                filters: [
                    {
                        field: 'urn',
                        values: sources,
                    },
                ],
            },
        },
    });

    if (loading) {
        return <Loading />;
    }

    const dataSources = (dataSourcesData?.search?.searchResults?.map((result) => result.entity) || []) as Entity[];

    const owner = dashboard?.ownership?.owners && dashboard?.ownership?.owners[0]?.owner;
    const displayName = entityRegistry.getDisplayName(EntityType.Dashboard, dashboard);

    return (
        <SummaryColumns>
            <MainSection>
                <SummaryHeader>{t('shared.generalInfo')}</SummaryHeader>

                {!!owner && <SummaryCreatedBySection owner={owner} />}
            </MainSection>

            <MainSection>
                <SummaryHeader>{t('shared.relatedAssets')}</SummaryHeader>
                <AssetSections>
                    {!!dataSources?.length && (
                        <MainSection>
                            <StyledTitle>
                                {t('shared.dataSources')}
                                <CountWrapper>
                                    <Badge
                                        count={dataSources.length ?? 0}
                                        overflowCount={Number.MAX_SAFE_INTEGER}
                                        size="sm"
                                        color="gray"
                                        showZero
                                        clickable={false}
                                    />
                                </CountWrapper>
                            </StyledTitle>
                            <EntitiesList>
                                {dataSources.map((dataSource) => (
                                    <Link to={entityRegistry.getEntityUrl(dataSource.type, dataSource.urn)}>
                                        <HoverEntityTooltip placement="bottom" entity={dataSource} showArrow={false}>
                                            <EntityItem>
                                                <PlatformIcon
                                                    platform={(dataSource as GenericEntityProperties)?.platform}
                                                    size={18}
                                                    alt={displayName}
                                                    entityType={dataSource.type as EntityType}
                                                />
                                                {entityRegistry.getDisplayName(
                                                    dataSource?.type as EntityType,
                                                    dataSource,
                                                )}
                                            </EntityItem>
                                        </HoverEntityTooltip>
                                    </Link>
                                ))}
                            </EntitiesList>
                        </MainSection>
                    )}

                    <VerticalDivider />
                    {!!charts?.length && (
                        <MainSection>
                            <StyledTitle>
                                {t('tab.contents')}
                                <CountWrapper>
                                    <Badge
                                        count={charts.length ?? 0}
                                        overflowCount={Number.MAX_SAFE_INTEGER}
                                        size="sm"
                                        color="gray"
                                        showZero
                                        clickable={false}
                                    />
                                </CountWrapper>
                            </StyledTitle>
                            <EntitiesList>
                                {charts.map((chart) => (
                                    <Link to={entityRegistry.getEntityUrl(chart.type, chart.urn)}>
                                        <HoverEntityTooltip placement="bottom" entity={chart} showArrow={false}>
                                            <EntityItem>
                                                <PlatformIcon
                                                    platform={(chart as GenericEntityProperties).platform}
                                                    size={18}
                                                    alt={displayName}
                                                    entityType={chart.type as EntityType}
                                                />
                                                {entityRegistry.getDisplayName(chart?.type as EntityType, chart)}
                                            </EntityItem>
                                        </HoverEntityTooltip>
                                    </Link>
                                ))}
                            </EntitiesList>
                        </MainSection>
                    )}
                </AssetSections>
            </MainSection>
        </SummaryColumns>
    );
}
