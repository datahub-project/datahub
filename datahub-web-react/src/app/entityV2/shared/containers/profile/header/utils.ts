import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { getFirstSubType } from '@app/entityV2/shared/utils';
import { getSubTypeDisplayName } from '@app/sharedV2/subTypeDisplayName';
import { EntityRegistry } from '@src/entityRegistryContext';

import { EntityType, StructuredPropertiesEntry } from '@types';

export function getDisplayedEntityType(
    entityData: GenericEntityProperties | null,
    entityRegistry: EntityRegistry,
    entityType: EntityType,
) {
    return (
        entityData?.entityTypeOverride ||
        getSubTypeDisplayName(getFirstSubType(entityData)) ||
        entityRegistry.getEntityName(entityType) ||
        ''
    );
}

export function getEntityPlatforms(entityType: EntityType | null, entityData: GenericEntityProperties | null) {
    const platform = entityType === EntityType.SchemaField ? entityData?.parent?.platform : entityData?.platform;
    const platforms =
        entityType === EntityType.SchemaField ? entityData?.parent?.siblingPlatforms : entityData?.siblingPlatforms;

    return { platform, platforms };
}

export function filterForAssetBadge(prop: StructuredPropertiesEntry, platformUrn?: string | null) {
    if (!prop.structuredProperty.settings?.showAsAssetBadge || prop.structuredProperty.settings?.isHidden) {
        return false;
    }
    const allowedPlatforms = prop.structuredProperty.definition?.allowedPlatforms;
    if (!allowedPlatforms || allowedPlatforms.length === 0) {
        return true;
    }
    if (!platformUrn) {
        return false;
    }
    return allowedPlatforms.some((p) => p.urn === platformUrn);
}
