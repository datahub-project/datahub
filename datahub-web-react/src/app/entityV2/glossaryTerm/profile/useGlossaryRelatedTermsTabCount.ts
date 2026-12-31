import useTermRelationshipGroups from '@app/entityV2/glossaryTerm/profile/useTermRelationshipGroups';
import { useEntityData } from '@app/entityV2/shared/EntityContext';

/** The Related Terms tab's badge: every related term the tab lists, from the same request. */
export default function useGlossaryRelatedTermsTabCount() {
    const { urn } = useEntityData();
    const { total, loaded } = useTermRelationshipGroups(urn);
    return loaded ? total : undefined;
}
