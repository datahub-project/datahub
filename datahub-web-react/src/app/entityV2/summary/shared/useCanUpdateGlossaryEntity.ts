import { useUserContext } from '@app/context/useUserContext';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { useIsReadOnly } from '@app/entityV2/shared/useIsReadOnly';

import { EntityType } from '@types';

export function useCanUpdateGlossaryEntity() {
    const { entityData, entityType } = useEntityData();
    const user = useUserContext();

    const isReadOnly = useIsReadOnly();
    const canManageGlossaries = !!user?.platformPrivileges?.manageGlossaries;
    const canManageChildren = !!entityData?.privileges?.canManageChildren;

    // Manage Glossary or manage children permission for Glossary terms and Glossary nodes
    const canUpdateGlossaryEntity =
        !isReadOnly &&
        (entityType === EntityType.GlossaryNode || entityType === EntityType.GlossaryTerm) &&
        (canManageGlossaries || canManageChildren);

    return canUpdateGlossaryEntity;
}
