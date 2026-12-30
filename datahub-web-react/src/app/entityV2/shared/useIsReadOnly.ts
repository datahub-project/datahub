import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { isReadOnlyEntity } from '@app/entityV2/shared/versioning/utils';

/** Whether the entity whose page this is can't be edited by anyone, whatever their privileges. */
export function useIsReadOnly(): boolean {
    return isReadOnlyEntity(useEntityData().entityData);
}
