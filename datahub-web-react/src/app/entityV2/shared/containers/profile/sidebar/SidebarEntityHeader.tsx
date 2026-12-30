import React from 'react';
import styled from 'styled-components';

import { useEntityData, useRefetch } from '@app/entityV2/shared/EntityContext';
import { DeprecationIcon } from '@app/entityV2/shared/components/styled/DeprecationIcon';
import EntityTitleLoadingSection from '@app/entityV2/shared/containers/profile/header/EntityHeaderLoadingSection';
import EntityName from '@app/entityV2/shared/containers/profile/header/EntityName';
import LifecycleStageBadge from '@app/entityV2/shared/containers/profile/header/LifecycleStageBadge';
import PlatformHeaderIcons from '@app/entityV2/shared/containers/profile/header/PlatformContent/PlatformHeaderIcons';
import StructuredPropertyBadge from '@app/entityV2/shared/containers/profile/header/StructuredPropertyBadge';
import { getParentEntities } from '@app/entityV2/shared/containers/profile/header/getParentEntities';
import { getDisplayedEntityType } from '@app/entityV2/shared/containers/profile/header/utils';
import { useIsReadOnly } from '@app/entityV2/shared/useIsReadOnly';
import VersioningBadge from '@app/entityV2/shared/versioning/VersioningBadge';
import ContextPath from '@app/previewV2/ContextPath';
import HealthIcon from '@app/previewV2/HealthIcon';
import NotesIcon from '@app/previewV2/NotesIcon';
import HorizontalScroller from '@app/sharedV2/carousel/HorizontalScroller';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { DataPlatform, EntityType, Post } from '@types';

const Wrapper = styled.div<{ $hasPlatformIcon?: boolean }>`
    padding: 0 ${(props) => (props.$hasPlatformIcon ? '16px' : '20px')};
`;

const TitleContainer = styled(HorizontalScroller)`
    display: flex;
    gap: 8px;
`;

const EntityDetailsContainer = styled.div`
    display: flex;
    flex-direction: column;
    gap: 5px;
`;

const NameWrapper = styled.div`
    display: flex;
    gap: 6px;
    align-items: center;

    font-size: 16px;
`;

const SidebarEntityHeader = () => {
    const { urn, entityType, entityData, loading } = useEntityData();
    const isReadOnly = useIsReadOnly();
    const refetch = useRefetch();
    const entityRegistry = useEntityRegistry();
    const entityUrl = entityRegistry.getEntityUrl(entityType, entityData?.urn as string);

    const displayedEntityType = getDisplayedEntityType(entityData, entityRegistry, entityType);

    const platform = entityType === EntityType.SchemaField ? entityData?.parent?.platform : entityData?.platform;
    const platforms =
        entityType === EntityType.SchemaField ? entityData?.parent?.siblingPlatforms : entityData?.siblingPlatforms;

    const parentEntities = getParentEntities(entityData, entityType);

    if (loading) {
        return (
            <Wrapper>
                <EntityTitleLoadingSection />
            </Wrapper>
        );
    }

    return (
        <Wrapper $hasPlatformIcon={!!platform}>
            <TitleContainer scrollButtonSize={18} scrollButtonOffset={platform ? 11 : 15}>
                {platform && (
                    <PlatformHeaderIcons
                        platform={platform as DataPlatform}
                        platforms={platforms as DataPlatform[]}
                        size={24}
                    />
                )}
                <EntityDetailsContainer>
                    <NameWrapper>
                        <EntityName isNameEditable={false} />
                        {!!entityData?.notes?.total && (
                            <NotesIcon notes={entityData?.notes?.relationships?.map((r) => r.entity as Post) || []} />
                        )}
                        {entityData?.deprecation?.deprecated && (
                            <DeprecationIcon
                                urn={urn}
                                deprecation={entityData?.deprecation}
                                showUndeprecate={!isReadOnly}
                                refetch={refetch}
                                showText={false}
                            />
                        )}
                        {entityData?.health && (
                            <HealthIcon
                                urn={urn}
                                health={entityData.health}
                                baseUrl={entityUrl}
                                isSnapshot={entityData.versionProperties?.isSnapshot}
                            />
                        )}
                        {entityData?.status?.lifecycleStage ? (
                            <LifecycleStageBadge lifecycleStage={entityData.status.lifecycleStage} />
                        ) : (
                            <StructuredPropertyBadge
                                structuredProperties={entityData?.structuredProperties}
                                platformUrn={(platform as DataPlatform | undefined)?.urn}
                            />
                        )}
                        <VersioningBadge
                            versionProperties={entityData?.versionProperties ?? undefined}
                            showPopover={false}
                        />
                    </NameWrapper>
                    <ContextPath
                        displayedEntityType={displayedEntityType}
                        entityType={entityType}
                        browsePaths={entityData?.browsePathV2}
                        parentEntities={parentEntities}
                    />
                </EntityDetailsContainer>
            </TitleContainer>
        </Wrapper>
    );
};

export default SidebarEntityHeader;
