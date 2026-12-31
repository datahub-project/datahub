import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { PreviewType } from '@app/entityV2/Entity';
import useRemoveRelatedTerms from '@app/entityV2/glossaryTerm/profile/useRemoveRelatedTerms';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import { SearchCardContext } from '@app/entityV2/shared/SearchCardContext';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useGetGlossaryTermQuery } from '@graphql/glossaryTerm.generated';
import { EntityType, TermRelationshipType } from '@types';

// The card's Remove Relationship button sits next to this menu, so Delete there was mistaken for it.
// Deleting the term stays available from its own page.
const HIDDEN_MENU_ITEMS = [EntityMenuItems.DELETE];

const ListItem = styled.div`
    position: relative;
    border: 1px solid ${(props) => props.theme.colors.border};
    border-radius: 11px;

    &:hover {
        border: 1px solid ${(props) => props.theme.colors.borderBrand};
    }
`;

const Profile = styled.div`
    display: flex;
    position: relative;
    overflow: hidden;
    padding: 16px;
`;

interface Props {
    urn: string;
    relationshipType: TermRelationshipType;
    // The relationship is stored on the other term (Contained by, Inherited by).
    isIncoming: boolean;
}

function RelatedTerm(props: Props) {
    const { urn, relationshipType, isIncoming } = props;

    const { t } = useTranslation('entity.types');
    const entityRegistry = useEntityRegistry();
    // Separate this from the profile's in-flight getGlossaryTerm. Sharing that request lets
    // unmounting the card cancel the profile fetch when the user opens this term.
    const { data, loading } = useGetGlossaryTermQuery({
        variables: { urn },
        skip: !urn,
        // Apollo 3 reads this from context, not the top-level watchQuery option.
        context: { queryDeduplication: false },
    });
    let displayName = '';
    if (data) {
        displayName = entityRegistry.getDisplayName(EntityType.GlossaryTerm, data.glossaryTerm);
    }
    const { onRemove, removeConfirmationModal } = useRemoveRelatedTerms(urn, relationshipType, displayName, isIncoming);

    if (loading) return null;

    return (
        <ListItem>
            <SearchCardContext.Provider
                value={{
                    showRemovalFromList: true,
                    removeText: t('glossaryTerm.removeRelationship'),
                    onRemove,
                    hiddenMenuItems: HIDDEN_MENU_ITEMS,
                }}
            >
                <Profile>
                    {entityRegistry.renderPreview(EntityType.GlossaryTerm, PreviewType.PREVIEW, data?.glossaryTerm)}
                </Profile>
            </SearchCardContext.Provider>
            {removeConfirmationModal}
        </ListItem>
    );
}

export default RelatedTerm;
