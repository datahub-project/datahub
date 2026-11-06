import i18next from 'i18next';
import React from 'react';

import { IconStyleType } from '@app/entityV2/Entity';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { EntityRegistry } from '@src/entityRegistryContext';

import { EntityType, QuickFilter } from '@types';

// Sits inline with the quick filter label, so the logo renders without the shared icon's tile padding.
const INLINE_ICON_STYLES = { padding: 0 };

export enum QuickFilterField {
    Platform = 'platform',
    Entity = '_entityType',
}

export function getQuickFilterDetails(quickFilter: QuickFilter, entityRegistry: EntityRegistry, iconColor: string) {
    let label = '';
    let icon: JSX.Element | null = null;
    if (quickFilter.field === QuickFilterField.Platform) {
        label = entityRegistry.getDisplayName(EntityType.DataPlatform, quickFilter.entity);
        const genericProps = entityRegistry.getGenericEntityProperties(EntityType.DataPlatform, quickFilter.entity);
        const logoUrl = genericProps?.platform?.properties?.logoUrl || '';
        if (logoUrl) {
            icon = (
                <PlatformIcon
                    platform={genericProps?.platform}
                    size={14}
                    alt={i18next.t('search:autoComplete.quickFilter.iconAlt')}
                    styles={INLINE_ICON_STYLES}
                />
            );
        } else {
            icon = entityRegistry.getIcon(EntityType.DataPlatform, 14, IconStyleType.ACCENT, iconColor);
        }
    } else if (quickFilter.field === QuickFilterField.Entity) {
        label = entityRegistry.getCollectionName(quickFilter.value as EntityType);
        icon = entityRegistry.getIcon(quickFilter.value as EntityType, 14, IconStyleType.ACCENT, iconColor);
    }

    return { label, icon };
}
