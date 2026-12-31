import { RelatedTermTypes, getRelatedTermTypeLabel } from '@app/entityV2/glossaryTerm/profile/RelatedTermTypes';
import {
    TermRelationshipGroup,
    getBuiltInRelationship,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import { relationshipColorIndex } from '@app/ontologyGraph/relationshipColor';

export type RelationshipPillProps = { colorIndex: number; customColor?: string };

/**
 * What a relationship in the group reads as from this term: the relationship's name when this term
 * stores it, its reverse name when the related term does (e.g. "Leads to" / "Led to by").
 */
export function getDirectionLabel(group: TermRelationshipGroup, isIncoming: boolean): string {
    const builtIn = getBuiltInRelationship(group.key);
    if (builtIn) {
        const key = (isIncoming && builtIn.incoming) || builtIn.outgoing;
        return getRelatedTermTypeLabel(RelatedTermTypes[key]);
    }
    return group.key;
}

export function hasTwoNames(group: TermRelationshipGroup): boolean {
    return getDirectionLabel(group, false) !== getDirectionLabel(group, true);
}

/** The label of a group's pill: both of its names when it reads differently from the other side. */
export function getGroupLabel(group: TermRelationshipGroup): string {
    const outgoing = getDirectionLabel(group, false);
    return hasTwoNames(group) ? `${outgoing} / ${getDirectionLabel(group, true)}` : outgoing;
}

/** The color of a group's pill, matching its edges and filter pill in the ontology graph. */
export function getGroupPill(group: TermRelationshipGroup): RelationshipPillProps {
    return { colorIndex: relationshipColorIndex(group.key) };
}
