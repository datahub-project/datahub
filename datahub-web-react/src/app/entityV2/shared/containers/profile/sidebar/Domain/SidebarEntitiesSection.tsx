import { Button } from '@components';
import React, { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory } from 'react-router';
import styled from 'styled-components/macro';

import { useEntityContext, useEntityData } from '@app/entityV2/shared/EntityContext';
import SidebarEntitiesLoadingSection from '@app/entityV2/shared/containers/profile/sidebar/Domain/SidebarEntitiesLoadingSection';
import {
    getContentsSummary,
    getContentsSummaryText,
    navigateToDomainEntities,
} from '@app/entityV2/shared/containers/profile/sidebar/Domain/utils';
import EmptySectionText from '@app/entityV2/shared/containers/profile/sidebar/EmptySectionText';
import { SidebarSection } from '@app/entityV2/shared/containers/profile/sidebar/SidebarSection';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useGetDomainEntitySummaryQuery } from '@graphql/domain.generated';

const Section = styled.div`
    display: flex;
    align-items: start;
    justify-content: start;
    flex-wrap: wrap;
`;

const SummaryText = styled.div`
    margin-right: 8px;
    text-wrap: wrap;
`;

const ViewAllButton = styled(Button)`
    align-self: flex-start;
`;

const SidebarEntitiesSection = () => {
    const { t } = useTranslation('entity.shared.containers');
    const { t: tc } = useTranslation('common.actions');
    const { urn, entityType } = useEntityData();
    const entityRegistry = useEntityRegistry();
    const { entityState } = useEntityContext();
    const history = useHistory();
    const { data, loading, refetch } = useGetDomainEntitySummaryQuery({
        variables: {
            urn,
        },
    });

    const shouldRefetch = entityState?.shouldRefetchContents;
    useEffect(() => {
        if (shouldRefetch) {
            refetch();
            entityState?.setShouldRefetchContents(false);
        }
    }, [shouldRefetch, entityState, refetch]);

    const contentsSummary = data?.aggregateAcrossEntities && getContentsSummary(data.aggregateAcrossEntities as any);
    const contentsCount = contentsSummary?.total || 0;
    const hasContents = contentsCount > 0;

    return (
        <SidebarSection
            title={t('sidebar.contents.sectionTitle')}
            key="Contents"
            content={
                <>
                    {loading && <SidebarEntitiesLoadingSection />}
                    {!loading &&
                        (hasContents ? (
                            <>
                                <Section>
                                    <SummaryText>
                                        {getContentsSummaryText(contentsSummary as any, entityRegistry)}
                                    </SummaryText>
                                    <ViewAllButton
                                        variant="text"
                                        color="gray"
                                        size="sm"
                                        onClick={() =>
                                            navigateToDomainEntities(urn, entityType, history, entityRegistry)
                                        }
                                    >
                                        {tc('viewAll')}
                                    </ViewAllButton>
                                </Section>
                            </>
                        ) : (
                            <EmptySectionText message={t('sidebar.contents.emptyText')} />
                        ))}
                </>
            }
        />
    );
};

export default SidebarEntitiesSection;
