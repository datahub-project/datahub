import { Badge } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import SummaryQuerySection from '@app/entityV2/chart/summary/SummaryQuerySection';
import { MainSection, StyledTitle, SummaryHeader, VerticalDivider } from '@app/entityV2/chart/summary/styledComponents';
import { useBaseEntity, useEntityData } from '@app/entityV2/shared/EntityContext';
import { SubType } from '@app/entityV2/shared/components/subtypes';
import { HorizontalList, SummaryColumns } from '@app/entityV2/shared/summary/ListComponents';
import SummaryCreatedBySection from '@app/entityV2/shared/summary/SummaryCreatedBySection';
import Loading from '@app/sharedV2/Loading';
import SummaryEntityCard from '@app/sharedV2/cards/SummaryEntityCard';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { GetChartQuery } from '@graphql/chart.generated';
import { Entity, EntityType } from '@types';

const CountWrapper = styled.span`
    margin-left: 8px;
`;

const FirstRow = styled.div`
    display: flex;
`;

const SectionContainer = styled.div`
    display: flex;
    flex-direction: column;
`;

export default function ChartSummaryOverview() {
    const { t } = useTranslation('entity.types');
    const { loading } = useEntityData();
    const chart = useBaseEntity<GetChartQuery>()?.chart;
    const entityRegistry = useEntityRegistry();

    // TODO: Fix casting
    // TODO: Check workbook + data source platform actually matches this entity's platform
    const workbook = chart?.parentContainers?.containers?.find((c) =>
        c.subTypes?.typeNames?.includes(SubType.TableauWorkbook),
    ) as Entity;

    // TODO: Calculate this better?
    const dataSources = (chart?.inputs?.relationships
        ?.map((r) => r.entity)
        ?.filter((e) => e?.__typename === 'Dataset') || []) as Entity[];

    const dashboards = (chart?.dashboards?.relationships?.map((r) => r.entity) || []) as Entity[];

    const owner = chart?.ownership?.owners && chart?.ownership?.owners[0]?.owner;

    const query = chart?.query?.rawQuery || '';

    if (loading) {
        return <Loading />;
    }

    return (
        <SummaryColumns>
            <MainSection>
                <SummaryHeader>{t('shared.generalInfo')}</SummaryHeader>
                <FirstRow>
                    {!!owner && <SummaryCreatedBySection owner={owner} />}

                    {!!dataSources?.length && (
                        <>
                            <VerticalDivider />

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
                                <HorizontalList>
                                    {dataSources.map((dataSource) => (
                                        <SummaryEntityCard key={dataSource.urn} entity={dataSource} />
                                    ))}
                                </HorizontalList>
                            </MainSection>
                        </>
                    )}
                    {!!query && (
                        <>
                            <VerticalDivider />

                            <SectionContainer>
                                <StyledTitle>{t('query.name')}</StyledTitle>
                                <SummaryQuerySection query={query} />
                            </SectionContainer>
                        </>
                    )}
                </FirstRow>
                {workbook && (
                    <>
                        <StyledTitle>{SubType.TableauWorkbook}</StyledTitle>
                        <SummaryEntityCard entity={workbook} />
                    </>
                )}
            </MainSection>
            {!!dashboards?.length && (
                <>
                    <StyledTitle>
                        {entityRegistry.getEntityName(EntityType.Dashboard)}
                        <CountWrapper>
                            <Badge
                                count={dashboards?.length ?? 0}
                                overflowCount={Number.MAX_SAFE_INTEGER}
                                size="sm"
                                color="gray"
                                showZero
                                clickable={false}
                            />
                        </CountWrapper>
                    </StyledTitle>
                    <HorizontalList>
                        {dashboards.map((dashboard) => (
                            <SummaryEntityCard key={dashboard.urn} entity={dashboard} />
                        ))}
                    </HorizontalList>
                </>
            )}
        </SummaryColumns>
    );
}
