import React, { useState } from 'react';
import styled from 'styled-components';

import GlossaryEntityIcon from '@app/glossaryV2/GlossaryEntityIcon';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import LogicalPlatformDefaultIcon from '@app/sharedV2/logical/LogicalPlatformDefaultIcon';
import { IconStyleType } from '@src/app/entityV2/Entity';
import { getPlatformNameFromEntityData } from '@src/app/entityV2/shared/utils';
import { useEntityRegistry } from '@src/app/useEntityRegistry';
import { Entity, EntityType, GlossaryNode, GlossaryTerm } from '@src/types.generated';

// The caller (DefaultEntityIcon) draws the circular surface, so the logo renders bare inside it.
const BARE_ICON_STYLES = { padding: 0, background: 'transparent' };

const EntityIcon = styled.div`
    display: flex;
    color: ${(props) => props.theme.colors.icon};
`;

interface Props {
    entity: Entity;
    size: number;
}

export function SingleEntityIcon({ entity, size }: Props) {
    const [isBrokenPlatformLogoUrl, setIsBrokenPlatformLogoUrl] = useState<boolean>(false);
    const entityRegistry = useEntityRegistry();

    const properties = entityRegistry.getGenericEntityProperties(entity.type, entity);
    const platformLogoUrl = properties?.platform?.properties?.logoUrl;
    const platformName = getPlatformNameFromEntityData(properties);

    if (entity.type === EntityType.GlossaryTerm || entity.type === EntityType.GlossaryNode) {
        return <GlossaryEntityIcon entity={entity as GlossaryTerm | GlossaryNode} size={size} />;
    }

    if (properties?.platform?.properties?.logical) {
        return <LogicalPlatformDefaultIcon size={size} />;
    }

    return (
        (platformLogoUrl && !isBrokenPlatformLogoUrl && (
            <PlatformIcon
                platform={properties?.platform}
                size={size}
                alt={platformName || ''}
                styles={BARE_ICON_STYLES}
                onError={() => setIsBrokenPlatformLogoUrl(true)}
            />
        )) || <EntityIcon>{entityRegistry.getIcon(entity.type, size, IconStyleType.ACCENT)}</EntityIcon>
    );
}
