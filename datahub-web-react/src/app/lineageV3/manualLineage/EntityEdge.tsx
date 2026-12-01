import { X } from '@phosphor-icons/react/dist/csr/X';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { DEFAULT_SYSTEM_ACTOR_URNS } from '@app/entityV2/shared/constants';
import UserAvatar from '@app/lineageV3/manualLineage/UserAvatar';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { Button, OverflowText, Text } from '@src/alchemy-components';

import { CorpUser, Entity } from '@types';

const EntityItem = styled.div`
    border-bottom: 1px solid ${(props) => props.theme.colors.border};
    display: flex;
    align-items: center;
    padding: 12px 0;
    justify-content: space-between;
`;
const PLATFORM_ICON_STYLES = { padding: 0 };

const PlatformLogoWrapper = styled.span`
    display: flex;
    margin-right: 8px;
`;

const NameAndLogoWrapper = styled.span`
    display: flex;
    align-items: center;
    max-width: 85%;
`;

const EntityName = styled(Text)`
    min-width: 0;
    white-space: nowrap;
`;

const AvatarWrapper = styled.div`
    display: flex;
    align-items: center;
    justify-content: center;
    cursor: pointer;
`;

interface Props {
    entity: Entity;
    removeEntity: (removedEntity: Entity) => void;
    createdOn?: number;
    createdActor?: CorpUser;
}

export default function EntityEdge({ entity, removeEntity, createdOn, createdActor }: Props) {
    const { t } = useTranslation('lineage');
    const { t: tcAction } = useTranslation('common.actions');
    const entityRegistry = useEntityRegistry();
    const genericProps = entityRegistry.getGenericEntityProperties(entity.type, entity);
    const platformLogoUrl = genericProps?.platform?.properties?.logoUrl;
    const shouldDisplayAvatar =
        createdActor && !DEFAULT_SYSTEM_ACTOR_URNS.includes(createdActor.urn) && createdActor.properties !== null;

    return (
        <EntityItem data-testid="lineage-entity-item">
            <NameAndLogoWrapper>
                {platformLogoUrl && (
                    <PlatformLogoWrapper>
                        <PlatformIcon
                            platform={genericProps?.platform}
                            alt={t('manualLineage.platformLogoAlt')}
                            size={16}
                            styles={PLATFORM_ICON_STYLES}
                        />
                    </PlatformLogoWrapper>
                )}{' '}
                <EntityName type="div" weight="bold">
                    <OverflowText text={entityRegistry.getDisplayName(entity.type, entity)} />
                </EntityName>
            </NameAndLogoWrapper>
            <AvatarWrapper>
                {shouldDisplayAvatar && (
                    <div style={{ marginRight: '10px' }}>
                        <UserAvatar createdActor={createdActor} createdOn={createdOn} />
                    </div>
                )}
                <Button
                    variant="text"
                    color="gray"
                    size="sm"
                    isCircle
                    icon={{ icon: X }}
                    aria-label={tcAction('remove')}
                    onClick={() => removeEntity(entity)}
                />
            </AvatarWrapper>
        </EntityItem>
    );
}
