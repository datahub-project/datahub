import type { ApolloClient } from '@apollo/client';

import { RelatedTermTypes } from '@app/entityV2/glossaryTerm/profile/RelatedTermTypes';

import type { GetRelatedTermsQuery } from '@graphql/glossary.generated';

export const RELATED_TERMS_PAGE_SIZE = 10;

/** A `getRelatedTerms` alias: one relationship type read in one direction. */
export type RelatedTermKey = keyof typeof RelatedTermTypes;

export const RELATED_TERM_KEYS = Object.keys(RelatedTermTypes) as RelatedTermKey[];

export type RelatedTermsTerm = NonNullable<GetRelatedTermsQuery['glossaryTerm']>;

/** How many relationships to ask for per alias; an alias not in `counts` asks for the first page. */
export function relatedTermsCountVariables(counts: Partial<Record<RelatedTermKey, number>>) {
    const countFor = (key: RelatedTermKey) => counts[key] ?? RELATED_TERMS_PAGE_SIZE;
    return {
        isRelatedTermsCount: countFor('isRelatedTerms'),
        hasRelatedTermsCount: countFor('hasRelatedTerms'),
        isAChildrenCount: countFor('isAChildren'),
        containedByCount: countFor('containedBy'),
        relatedTermsCount: countFor('relatedTerms'),
        relatedTermsIncomingCount: countFor('relatedTermsIncoming'),
        hasValueCount: countFor('hasValue'),
        isValueOfCount: countFor('isValueOf'),
        synonymOfCount: countFor('synonymOf'),
        synonymWithCount: countFor('synonymWith'),
        antonymOfCount: countFor('antonymOf'),
        antonymWithCount: countFor('antonymWith'),
        translatesToCount: countFor('translatesTo'),
        translatedFromCount: countFor('translatedFrom'),
    };
}

export function relationshipGroup(term: RelatedTermsTerm | null | undefined, key: RelatedTermKey) {
    return term?.[key] ?? null;
}

export function refreshRelatedTerms(client: Pick<ApolloClient<unknown>, 'refetchQueries'>) {
    return client.refetchQueries({ include: ['getRelatedTerms'] }).catch((refreshError: unknown) => {
        console.error('Failed to refresh glossary related terms', refreshError);
    });
}
