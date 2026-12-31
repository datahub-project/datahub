import { RelatedTermTypes } from '@app/entityV2/glossaryTerm/profile/RelatedTermTypes';

import type { GetRelatedTermsQuery } from '@graphql/glossary.generated';

export type RelatedTermKey = keyof typeof RelatedTermTypes;

export const RELATED_TERM_MENU_KEYS = Object.keys(RelatedTermTypes) as RelatedTermKey[];

export type RelatedTermsTerm = NonNullable<GetRelatedTermsQuery['glossaryTerm']>;

export function relationshipGroup(term: RelatedTermsTerm | null | undefined, key: RelatedTermKey) {
    if (!term) {
        return null;
    }
    const group = (term as Record<string, RelatedTermsTerm[keyof RelatedTermsTerm] | null | undefined>)[key];
    return group ?? null;
}
