import {
    RELATED_TERMS_PAGE_SIZE,
    RELATIONSHIP_TYPE_FIELD,
    ServerFacet,
    ServerRelationship,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';

import { GetTermRelationshipPagesQuery, GetTermRelationshipPagesQueryVariables } from '@graphql/glossary.generated';
import { Entity, RelationshipDirection } from '@types';

// DataHub Core reads a term's relationships one type and direction at a time, from the
// getTermRelationshipPages aliases. These turn them into the relationships and counts the views
// share with DataHub Cloud's relationship search, so the views stay the same on both.

type PageTerm = NonNullable<GetTermRelationshipPagesQuery['glossaryTerm']>;

type PageAlias = Exclude<keyof PageTerm, 'urn' | '__typename'>;

/** Each alias: one direction of one relationship type, by its name in the graph index. */
const PAGE_ALIASES: { alias: PageAlias; relationshipType: string; direction: RelationshipDirection }[] = [
    { alias: 'isRelatedTerms', relationshipType: 'IsA', direction: RelationshipDirection.Outgoing },
    { alias: 'isAChildren', relationshipType: 'IsA', direction: RelationshipDirection.Incoming },
    { alias: 'hasRelatedTerms', relationshipType: 'HasA', direction: RelationshipDirection.Outgoing },
    { alias: 'containedBy', relationshipType: 'HasA', direction: RelationshipDirection.Incoming },
    { alias: 'relatedTo', relationshipType: 'IsRelatedTo', direction: RelationshipDirection.Outgoing },
    { alias: 'relatedFrom', relationshipType: 'IsRelatedTo', direction: RelationshipDirection.Incoming },
    { alias: 'synonymOf', relationshipType: 'IsSynonymOf', direction: RelationshipDirection.Outgoing },
    { alias: 'synonymWith', relationshipType: 'IsSynonymOf', direction: RelationshipDirection.Incoming },
    { alias: 'antonymOf', relationshipType: 'IsAntonymOf', direction: RelationshipDirection.Outgoing },
    { alias: 'antonymWith', relationshipType: 'IsAntonymOf', direction: RelationshipDirection.Incoming },
    { alias: 'translatesTo', relationshipType: 'TranslatesTo', direction: RelationshipDirection.Outgoing },
    { alias: 'translatedFrom', relationshipType: 'TranslatesTo', direction: RelationshipDirection.Incoming },
    { alias: 'hasValue', relationshipType: 'HasValue', direction: RelationshipDirection.Outgoing },
    { alias: 'isValueOf', relationshipType: 'HasValue', direction: RelationshipDirection.Incoming },
];

/** How many relationships of each type and direction have been asked for, beyond the first page. */
export type PageCounts = Partial<Record<PageAlias, number>>;

export function pageVariables(urn: string, counts: PageCounts): GetTermRelationshipPagesQueryVariables {
    const variables: GetTermRelationshipPagesQueryVariables = { urn };
    PAGE_ALIASES.forEach(({ alias }) => {
        variables[`${alias}Count`] = counts[alias] ?? RELATED_TERMS_PAGE_SIZE;
    });
    return variables;
}

/** The term's loaded relationships, and how many it has of each type, as the relationship search returns them. */
export function toServerResults(term: PageTerm | null | undefined): {
    relationships: ServerRelationship[];
    facets: ServerFacet[];
} {
    const relationships: ServerRelationship[] = [];
    const counts = new Map<string, number>();
    PAGE_ALIASES.forEach(({ alias, relationshipType, direction }) => {
        const page = term?.[alias];
        (page?.relationships ?? []).forEach((relationship) => {
            if (relationship?.entity) {
                relationships.push({ relationshipType, direction, entity: relationship.entity as Entity });
            }
        });
        counts.set(relationshipType, (counts.get(relationshipType) ?? 0) + (page?.total ?? 0));
    });
    // The search lists the types with the most relationships first, and leaves out those with none.
    const aggregations = Array.from(counts, ([value, count]) => ({ value, count }))
        .filter(({ count }) => count > 0)
        .sort((a, b) => b.count - a.count);
    return { relationships, facets: [{ field: RELATIONSHIP_TYPE_FIELD, aggregations }] };
}

/** The type and direction pages of the given relationship types that have more to load. */
export function pagesWithMore(term: PageTerm | null | undefined, relationshipTypes: string[]): PageAlias[] {
    return PAGE_ALIASES.filter(({ alias, relationshipType }) => {
        const page = term?.[alias];
        return relationshipTypes.includes(relationshipType) && (page?.relationships?.length ?? 0) < (page?.total ?? 0);
    }).map(({ alias }) => alias);
}
