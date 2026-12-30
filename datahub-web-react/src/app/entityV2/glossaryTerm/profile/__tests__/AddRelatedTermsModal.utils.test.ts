import { describe, expect, it } from 'vitest';

import { buildAddRelatedTermsInputs } from '@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal.utils';

import { TermRelationshipType } from '@types';

const THIS = 'urn:li:glossaryTerm:this';
const A = 'urn:li:glossaryTerm:a';
const B = 'urn:li:glossaryTerm:b';

describe('buildAddRelatedTermsInputs', () => {
    it('stores a relationship on this term in one write', () => {
        expect(buildAddRelatedTermsInputs(THIS, [A, B], 'hasValue')).toEqual([
            { urn: THIS, termUrns: [A, B], relationshipType: TermRelationshipType.HasValue },
        ]);
    });

    it('stores a translation from another term on that term', () => {
        expect(buildAddRelatedTermsInputs(THIS, [A], 'translatedFrom')).toEqual([
            { urn: A, termUrns: [THIS], relationshipType: TermRelationshipType.TranslatesTo },
        ]);
    });

    it('stores a reverse relationship on each picked term, pointing back at this term', () => {
        expect(buildAddRelatedTermsInputs(THIS, [A, B], 'containedBy')).toEqual([
            { urn: A, termUrns: [THIS], relationshipType: TermRelationshipType.HasA },
            { urn: B, termUrns: [THIS], relationshipType: TermRelationshipType.HasA },
        ]);
    });
});
