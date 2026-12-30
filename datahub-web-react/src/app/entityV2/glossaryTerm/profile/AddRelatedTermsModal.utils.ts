import { RelatedTermKey } from '@app/entityV2/glossaryTerm/profile/relatedTermsQuery';
import { TERM_RELATIONSHIPS } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';

import { RelatedTermsInput } from '@types';

/** The relationships a term can be given, in each direction, in the order the picker lists them. */
export const ADDABLE_RELATIONSHIP_KEYS: RelatedTermKey[] = [
    'isRelatedTerms',
    'isAChildren',
    'hasRelatedTerms',
    'containedBy',
    'relatedTerms',
    'synonymOf',
    'antonymOf',
    'translatesTo',
    'translatedFrom',
    'hasValue',
    'isValueOf',
];

/**
 * The writes that relate the picked terms to this term. A relationship is stored on its source, so
 * a reverse one ("Contained by") is written on each picked term, pointing back at this term.
 */
export function buildAddRelatedTermsInputs(
    termUrn: string,
    pickedUrns: string[],
    key: RelatedTermKey,
): RelatedTermsInput[] {
    const relationship = TERM_RELATIONSHIPS.find((r) => r.outgoing === key || r.incoming === key);
    if (!relationship || !pickedUrns.length) return [];
    const { relationshipType } = relationship;
    if (relationship.outgoing === key) {
        return [{ urn: termUrn, termUrns: pickedUrns, relationshipType }];
    }
    return pickedUrns.map((pickedUrn) => ({ urn: pickedUrn, termUrns: [termUrn], relationshipType }));
}
