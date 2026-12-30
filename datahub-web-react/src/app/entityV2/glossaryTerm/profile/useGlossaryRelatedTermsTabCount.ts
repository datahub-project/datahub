import useTermRelationships from '@app/entityV2/glossaryTerm/profile/useTermRelationships';
import { useEntityData } from '@app/entityV2/shared/EntityContext';

export default function useGlossaryRelatedTermsTabCount() {
    const { urn } = useEntityData();
    // Same first-page request as the Related Terms tab, so the badge and the list share it.
    const { total, loaded } = useTermRelationships(urn);
    return loaded ? total : undefined;
}
