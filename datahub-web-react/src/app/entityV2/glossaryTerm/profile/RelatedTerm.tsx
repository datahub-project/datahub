import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { PreviewType } from '@app/entityV2/Entity';
import RelationshipTypePill from '@app/entityV2/glossaryTerm/profile/RelationshipTypePill';
import { RelatedTermItem, getDirectionLabel } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import { SearchCardContext } from '@app/entityV2/shared/SearchCardContext';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useGetGlossaryTermQuery } from '@graphql/glossaryTerm.generated';
import { EntityType } from '@types';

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

// Its own row under the card, so it never covers the breadcrumb of a compact card.
const RelationshipBadgeRow = styled.div`
    display: flex;
    justify-content: flex-end;
    padding: 0 16px 12px;
`;

interface Props {
    item: RelatedTermItem;
    /** Omitted when the viewer can't remove the relationship. */
    onRemove?: (displayName: string) => void;
}

function RelatedTerm({ item, onRemove }: Props) {
    const { t } = useTranslation('entity.types');
    const entityRegistry = useEntityRegistry();
    // Separate this from the profile's in-flight getGlossaryTerm. Sharing that request lets
    // unmounting the card cancel the profile fetch when the user opens this term.
    const { data, loading } = useGetGlossaryTermQuery({
        variables: { urn: item.urn },
        skip: !item.urn,
        // Apollo 3 reads this from context, not the top-level watchQuery option.
        context: { queryDeduplication: false },
    });
    const term = data?.glossaryTerm ?? item.entity;
    const displayName = term ? entityRegistry.getDisplayName(EntityType.GlossaryTerm, term) : item.urn;

    if (loading && !data) return null;

    return (
        <ListItem data-testid={`related-term-card-${item.urn}`}>
            <SearchCardContext.Provider
                value={{
                    showRemovalFromList: !!onRemove,
                    removeText: t('glossaryTerm.removeRelationship'),
                    onRemove: () => onRemove?.(displayName),
                    hiddenMenuItems: HIDDEN_MENU_ITEMS,
                }}
            >
                <Profile>
                    {entityRegistry.renderPreview(EntityType.GlossaryTerm, PreviewType.PREVIEW, data?.glossaryTerm)}
                </Profile>
            </SearchCardContext.Provider>
            <RelationshipBadgeRow>
                <RelationshipTypePill
                    label={getDirectionLabel(item.groupKey, item.isIncoming)}
                    groupKey={item.groupKey}
                    size="xs"
                    dataTestId="related-term-relationship-badge"
                />
            </RelationshipBadgeRow>
        </ListItem>
    );
}

export default RelatedTerm;
