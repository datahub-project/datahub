import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { PreviewType } from '@app/entityV2/Entity';
import { RelationshipPillProps } from '@app/entityV2/glossaryTerm/profile/relationshipGroupDisplay';
import { RelatedTermItem } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import { SearchCardContext } from '@app/entityV2/shared/SearchCardContext';
import RelationshipTypePill from '@app/ontologyGraph/RelationshipTypePill';
import { useEntityRegistry } from '@app/useEntityRegistry';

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
    padding: 16px 24px;
`;

const RelationshipBadgeRow = styled.div`
    display: flex;
    justify-content: flex-end;
    padding: 0 16px 12px;
`;

interface Props {
    item: RelatedTermItem;
    /** What the relationship reads as from the term whose page this is. */
    typeBadge: string;
    /** The relationship's ontology color, so the badge matches its pill everywhere else. */
    typePill: RelationshipPillProps;
    /** Omitted when the relationship can't be removed from this term. */
    onRemove?: (displayName: string) => void;
}

function RelatedTerm({ item, typeBadge, typePill, onRemove }: Props) {
    const { entity } = item;
    const { t } = useTranslation('entity.types');
    const entityRegistry = useEntityRegistry();

    if (!entity) return null;
    const displayName = entityRegistry.getDisplayName(entity.type, entity);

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
                <Profile>{entityRegistry.renderPreview(entity.type, PreviewType.PREVIEW, entity)}</Profile>
            </SearchCardContext.Provider>
            <RelationshipBadgeRow>
                <RelationshipTypePill label={typeBadge} size="xs" {...typePill} />
            </RelationshipBadgeRow>
        </ListItem>
    );
}

export default RelatedTerm;
