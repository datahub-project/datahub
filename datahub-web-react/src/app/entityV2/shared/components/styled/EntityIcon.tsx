import React from 'react';
import { useTheme } from 'styled-components';

import { IconStyleType } from '@app/entityV2/Entity';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Entity } from '@types';

// Inline next to text, so drop PlatformIcon's tile padding and background.
const INLINE_ICON_STYLES = { padding: 0, background: 'transparent' };

interface Props {
    entity: Entity;
    size?: number;
}

export default function EntityIcon({ entity, size = 14 }: Props) {
    const entityRegistry = useEntityRegistry();
    const theme = useTheme();
    const genericEntityProps = entityRegistry.getGenericEntityProperties(entity.type, entity);
    const platform = genericEntityProps?.platform;
    const icon = platform?.properties?.logoUrl ? (
        <PlatformIcon platform={platform} size={size} styles={INLINE_ICON_STYLES} />
    ) : (
        entityRegistry.getIcon(entity.type, size, IconStyleType.ACCENT, theme.colors.text)
    );

    return <>{icon}</>;
}
