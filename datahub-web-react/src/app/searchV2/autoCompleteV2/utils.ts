import { getSubTypeDisplayName } from '@app/sharedV2/subTypeDisplayName';
import EntityRegistry from '@src/app/entityV2/EntityRegistry';
import { Entity } from '@src/types.generated';

export function getEntityDisplayType(entity: Entity, registry: EntityRegistry) {
    const properties = registry.getGenericEntityProperties(entity.type, entity);

    const subtype = registry.getFirstSubType(properties);
    const entityName = registry.getEntityName(entity.type);

    return subtype ? getSubTypeDisplayName(subtype) : entityName;
}
