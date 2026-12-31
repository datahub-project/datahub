import { TermRelationshipGroup, isCustomGroup } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import { useEntityData } from '@app/entityV2/shared/EntityContext';

import { EntityPrivileges } from '@types';

export type TermRelationshipPrivileges = {
    canEditBuiltIn: boolean;
    canAdd: boolean;
};

/** Built-in relationships are written as the term's related terms, which managing the term allows. */
function getBuiltInRelationshipPrivileges(termPrivileges: Partial<EntityPrivileges> | null | undefined) {
    return { canEdit: !!termPrivileges?.canManageEntity };
}

export function canEditGroup(privileges: TermRelationshipPrivileges, group: TermRelationshipGroup): boolean {
    return !isCustomGroup(group) && privileges.canEditBuiltIn;
}

/** What the viewer may change about the profiled term's relationships. Every relationship view asks this. */
export default function useTermRelationshipPrivileges(): TermRelationshipPrivileges {
    const { entityData } = useEntityData();
    const builtIn = getBuiltInRelationshipPrivileges(entityData?.privileges);
    return {
        canEditBuiltIn: builtIn.canEdit,
        canAdd: builtIn.canEdit,
    };
}
