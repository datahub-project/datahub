import { useEntityData } from '@app/entityV2/shared/EntityContext';

/**
 * Whether the viewer may add and remove this term's relationships. Managing the term is what the
 * add and remove mutations check; a relationship stored on the other term also needs that term's
 * permission, which the mutation checks when it is removed.
 */
export default function useTermRelationshipPrivileges(): { canEdit: boolean } {
    const { entityData } = useEntityData();
    return { canEdit: !!entityData?.privileges?.canManageEntity };
}
