import { Divider, OverflowText, Pill, Text } from '@components';
import React from 'react';
import styled from 'styled-components/macro';

import { getFirstSubType, getPlatformName } from '@app/entityV2/shared/utils';
import AutoCompleteEntityIcon from '@app/searchV2/autoComplete/AutoCompleteEntityIcon';
import AutoCompletePlatformNames from '@app/searchV2/autoComplete/AutoCompletePlatformNames';
import { SuggestionText } from '@app/searchV2/autoComplete/styledComponents';
import { getAutoCompleteEntityText } from '@app/searchV2/autoComplete/utils';
import ParentEntities from '@app/searchV2/filters/ParentEntities';
import { getParentEntities } from '@app/searchV2/filters/utils';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Entity, EntityType } from '@types';

const EntityName = styled(OverflowText)`
    white-space: nowrap;
`;

const AutoCompleteEntityWrapper = styled.div`
    display: flex;
    justify-content: space-between;
    width: 100%;
    align-items: center;
`;

const IconsContainer = styled.div`
    display: flex;
    gap: 4px;
`;

const ContentWrapper = styled.div`
    display: flex;
    align-items: center;
    overflow: hidden;
`;

const SubtypeWrapper = styled.div`
    flex-shrink: 0;
    margin-right: 8px;
`;

const ItemHeader = styled.div`
    display: flex;
    align-items: center;
    margin-bottom: 3px;
    gap: 8px;
    font-size: 12px;
`;

// ItemHeader's gap already spaces the divider, so drop the divider's own side margins.
const PlatformDivider = styled(Divider)`
    margin: 0;
`;

interface Props {
    query: string;
    entity: Entity;
    siblings?: Array<Entity>;
    hasParentTooltip: boolean;
}

// TODO: Migrate from using parent entities to using BrowsePathsV2 to mimic search card
export default function AutoCompleteEntity({ query, entity, siblings, hasParentTooltip }: Props) {
    const entityRegistry = useEntityRegistry();
    const genericEntityProps = entityRegistry.getGenericEntityProperties(entity.type, entity);
    const displayName = entityRegistry.getDisplayName(entity.type, entity);
    const { matchedText, unmatchedText } = getAutoCompleteEntityText(displayName, query);
    const entities = siblings?.length ? siblings : [entity];
    const platformsToShow =
        /* Only show sibling platforms if there are > 0 explicitly included siblings */
        siblings?.length
            ? genericEntityProps?.siblingPlatforms
            : (genericEntityProps?.platform && [genericEntityProps?.platform]) || undefined;
    const platforms =
        platformsToShow
            ?.map(
                (platform) =>
                    getPlatformName(
                        entityRegistry.getGenericEntityProperties(EntityType.DataPlatform, platform)?.platform,
                    ) || '',
            )
            .filter(Boolean) ?? [];

    const parentContainers = genericEntityProps?.parentContainers?.containers || [];

    const subtype = getFirstSubType(genericEntityProps);

    // Parent entities are either a) containers or b) entity-type specific parents (glossary nodes, domains, etc)
    const parentEntities = (parentContainers?.length && parentContainers) || getParentEntities(entity) || [];

    const showPlatforms = !!platforms.length;
    const showPlatformDivider = !!platforms.length && !!parentContainers.length;
    const showParentEntities = !!parentEntities?.length;
    const showHeader = showPlatforms || showParentEntities;

    return (
        <AutoCompleteEntityWrapper data-testid={`auto-complete-entity-name-${displayName}`}>
            <ContentWrapper>
                <SuggestionText>
                    {showHeader && (
                        <ItemHeader>
                            <IconsContainer>
                                {entities.map((ent) => (
                                    <AutoCompleteEntityIcon key={ent.urn} entity={ent} />
                                ))}
                            </IconsContainer>
                            {showPlatforms && <AutoCompletePlatformNames platforms={platforms} />}
                            {showPlatformDivider && <PlatformDivider type="vertical" />}
                            {showParentEntities && <ParentEntities parentEntities={parentEntities} />}
                        </ItemHeader>
                    )}
                    <EntityName tooltip={displayName} showTooltip={!hasParentTooltip}>
                        <Text type="span" size="inherit" weight="semiBold">
                            {matchedText}
                        </Text>
                        {unmatchedText}
                    </EntityName>
                </SuggestionText>
            </ContentWrapper>
            {subtype && (
                <SubtypeWrapper>
                    <Pill label={subtype.toLocaleLowerCase()} size="sm" variant="outline" color="gray" />
                </SubtypeWrapper>
            )}
        </AutoCompleteEntityWrapper>
    );
}
