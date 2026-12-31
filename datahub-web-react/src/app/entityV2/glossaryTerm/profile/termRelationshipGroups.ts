import { RelatedTermKey } from '@app/entityV2/glossaryTerm/profile/relatedTermsQuery';

import { Entity, RelationshipDirection, TermRelationshipType } from '@types';

/** How many relationships the Related Terms tab loads at a time. */
export const RELATED_TERMS_PAGE_SIZE = 20;

/** The views of a term's relationships list other terms only, so every request asks for just those. */
export const RELATED_ENTITY_TYPES = ['glossaryTerm'];

export const RELATIONSHIP_TYPE_FIELD = 'relationshipType';

export type RelatedTermItem = {
    urn: string;
    entity?: Entity;
    /** The relationship is stored on the related entity, not on the term whose page this is. */
    isIncoming: boolean;
    /** The key of the group the relationship belongs to. */
    groupKey: string;
};

export type TermRelationshipGroup = {
    /** The relationship type's name in the graph index. */
    key: string;
    /**
     * How many relationships the term has of this type, in either direction, loaded or not. Unset
     * when unknown, and then no number is shown.
     */
    count?: number;
};

type BuiltInRelationship = {
    relationshipType: TermRelationshipType;
    /** What the relationship is listed as on the term that stores it. */
    outgoing: RelatedTermKey;
    /** What it is listed as on the related term. Unset when it reads the same from both. */
    incoming?: RelatedTermKey;
};

/** The built-in relationship types, by the name the graph index and the ontology graph key them by. */
export const BUILT_IN_RELATIONSHIPS: Record<string, BuiltInRelationship> = {
    HasA: { relationshipType: TermRelationshipType.HasA, outgoing: 'hasRelatedTerms', incoming: 'containedBy' },
    IsA: { relationshipType: TermRelationshipType.IsA, outgoing: 'isRelatedTerms', incoming: 'isAChildren' },
    IsRelatedTo: { relationshipType: TermRelationshipType.IsRelatedTo, outgoing: 'relatedTermsMerged' },
    IsSynonymOf: { relationshipType: TermRelationshipType.SynonymOf, outgoing: 'synonymsMerged' },
    IsAntonymOf: { relationshipType: TermRelationshipType.AntonymOf, outgoing: 'antonymsMerged' },
    TranslatesTo: {
        relationshipType: TermRelationshipType.TranslatesTo,
        outgoing: 'translatesTo',
        incoming: 'translatedFrom',
    },
    HasValue: { relationshipType: TermRelationshipType.HasValue, outgoing: 'hasValue', incoming: 'isValueOf' },
};

/** Undefined for an unknown key, such as a stale filter in the URL. */
export function getBuiltInRelationship(key: string): BuiltInRelationship | undefined {
    return Object.prototype.hasOwnProperty.call(BUILT_IN_RELATIONSHIPS, key) ? BUILT_IN_RELATIONSHIPS[key] : undefined;
}

export function isCustomGroup(group: TermRelationshipGroup): boolean {
    return !getBuiltInRelationship(group.key);
}

/** Whether the relationship reads differently from the related term's side. */
export function isDirected(group: TermRelationshipGroup): boolean {
    return !!getBuiltInRelationship(group.key)?.incoming;
}

/** One of a term's relationships, read from the graph index. */
export type ServerRelationship = { relationshipType: string; direction: RelationshipDirection; entity: Entity };
/** How many relationships a term has of each value of a field. */
export type ServerFacet = { field: string; aggregations: { value: string; count: number }[] };

/**
 * A term's relationship groups with their counts, in the order the server lists them: one per
 * relationship type, holding both directions. A term linked both ways in an undirected type counts
 * twice.
 */
export function buildTermRelationshipGroups(facets: ServerFacet[]): TermRelationshipGroup[] {
    const aggregations = facets.find((facet) => facet.field === RELATIONSHIP_TYPE_FIELD)?.aggregations ?? [];
    return aggregations.map(({ value, count }) => ({ key: value, count }));
}

/** The same groups for when their counts are missing or cover only part of the term's relationships. */
export function withoutCounts(groups: TermRelationshipGroup[]): TermRelationshipGroup[] {
    return groups.map((group) => ({ ...group, count: undefined }));
}

/** Undefined when any group's count is. */
export function sumCounts(groups: TermRelationshipGroup[]): number | undefined {
    return groups.reduce<number | undefined>(
        (sum, { count }) => (sum === undefined || count === undefined ? undefined : sum + count),
        0,
    );
}

/**
 * The relationships as the views list them, each under its group. One that belongs to none of the
 * groups is left out, as is the second of two that link the same entity in an undirected group.
 */
export function toRelatedTermItems(
    relationships: ServerRelationship[],
    groups: TermRelationshipGroup[],
): RelatedTermItem[] {
    const groupByKey = new Map(groups.map((group) => [group.key, group]));
    const seen = new Set<string>();
    return relationships.flatMap(({ relationshipType, direction, entity }) => {
        const group = groupByKey.get(relationshipType);
        if (!group) return [];
        const isIncoming = direction === RelationshipDirection.Incoming;
        const id = `${group.key}|${isDirected(group) && isIncoming}|${entity.urn}`;
        if (seen.has(id)) return [];
        seen.add(id);
        return [{ urn: entity.urn, entity: entity as Entity, isIncoming, groupKey: group.key }];
    });
}

/** What tells one listed relationship from every other in a list. */
export function getItemId(item: RelatedTermItem): string {
    return `${item.groupKey}|${item.isIncoming}|${item.urn}`;
}
