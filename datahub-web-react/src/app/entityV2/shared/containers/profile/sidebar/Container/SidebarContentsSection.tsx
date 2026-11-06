import { Button } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory } from 'react-router';
import styled from 'styled-components/macro';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import SidebarContentsLoadingSection from '@app/entityV2/shared/containers/profile/sidebar/Container/SidebarContentsLoadingSection';
import {
    getContentsSummary,
    getContentsSummaryText,
    navigateToContainerContents,
} from '@app/entityV2/shared/containers/profile/sidebar/Container/utils';
import EmptySectionText from '@app/entityV2/shared/containers/profile/sidebar/EmptySectionText';
import { SidebarSection } from '@app/entityV2/shared/containers/profile/sidebar/SidebarSection';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useGetContainerEntitySummaryQuery } from '@graphql/container.generated';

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

const SidebarContentsSection = () => {
    const { t } = useTranslation('entity.shared.containers');
    const { t: tc } = useTranslation('common.actions');
    const { urn, entityType } = useEntityData();
    const entityRegistry = useEntityRegistry();
    const history = useHistory();
    const { data, loading } = useGetContainerEntitySummaryQuery({
        variables: {
            urn,
        },
        fetchPolicy: 'cache-first',
    });

    const contentsSummary = data?.aggregateAcrossEntities && getContentsSummary(data.aggregateAcrossEntities as any);
    const contentsCount = contentsSummary?.total || 0;
    const hasContents = contentsCount > 0;

    return (
        <SidebarSection
            title={t('sidebar.contents.sectionTitle')}
            key="Contents"
            content={
                <>
                    {loading && <SidebarContentsLoadingSection />}
                    {!loading &&
                        (hasContents ? (
                            <Section>
                                <SummaryText>
                                    {getContentsSummaryText(contentsSummary as any, entityRegistry)}
                                </SummaryText>
                                <ViewAllButton
                                    variant="text"
                                    color="gray"
                                    size="sm"
                                    onClick={() =>
                                        navigateToContainerContents(urn, entityType, history, entityRegistry)
                                    }
                                >
                                    {tc('viewAll')}
                                </ViewAllButton>
                            </Section>
                        ) : (
                            <EmptySectionText message={t('sidebar.contents.emptyText')} />
                        ))}
                </>
            }
        />
    );
};

export default SidebarContentsSection;
