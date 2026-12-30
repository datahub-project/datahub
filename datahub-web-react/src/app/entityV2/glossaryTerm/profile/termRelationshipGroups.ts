import { RelatedTermTypes, getRelatedTermTypeLabel } from '@app/entityV2/glossaryTerm/profile/RelatedTermTypes';
import {
    RelatedTermKey,
    RelatedTermsTerm,
    relationshipGroup,
} from '@app/entityV2/glossaryTerm/profile/relatedTermsQuery';

import { Entity, TermRelationshipType } from '@types';

/** A relationship type, keyed by its name in the graph index. */
export type TermRelationshipGroupKey =
    | 'IsA'
    | 'HasA'
    | 'IsRelatedTo'
    | 'HasValue'
    | 'IsSynonymOf'
    | 'IsAntonymOf'
    | 'TranslatesTo';

type BuiltInRelationship = {
    key: TermRelationshipGroupKey;
    relationshipType: TermRelationshipType;
    /** The alias listing relationships this term stores. */
    outgoing: RelatedTermKey;
    /** The alias listing relationships the related term stores, pointing at this term. */
    incoming: RelatedTermKey;
    /** Reads the same from both terms, so a pair stored on both is listed once. */
    isSymmetric?: boolean;
};

export const TERM_RELATIONSHIPS: BuiltInRelationship[] = [
    { key: 'IsA', relationshipType: TermRelationshipType.IsA, outgoing: 'isRelatedTerms', incoming: 'isAChildren' },
    { key: 'HasA', relationshipType: TermRelationshipType.HasA, outgoing: 'hasRelatedTerms', incoming: 'containedBy' },
    {
        key: 'IsRelatedTo',
        relationshipType: TermRelationshipType.IsRelatedTo,
        outgoing: 'relatedTerms',
        incoming: 'relatedTermsIncoming',
        isSymmetric: true,
    },
    { key: 'HasValue', relationshipType: TermRelationshipType.HasValue, outgoing: 'hasValue', incoming: 'isValueOf' },
    {
        key: 'IsSynonymOf',
        relationshipType: TermRelationshipType.SynonymOf,
        outgoing: 'synonymOf',
        incoming: 'synonymWith',
        isSymmetric: true,
    },
    {
        key: 'IsAntonymOf',
        relationshipType: TermRelationshipType.AntonymOf,
        outgoing: 'antonymOf',
        incoming: 'antonymWith',
        isSymmetric: true,
    },
    {
        key: 'TranslatesTo',
        relationshipType: TermRelationshipType.TranslatesTo,
        outgoing: 'translatesTo',
        incoming: 'translatedFrom',
    },
];

export function getRelationship(key: string): BuiltInRelationship | undefined {
    return TERM_RELATIONSHIPS.find((relationship) => relationship.key === key);
}

export type RelatedTermItem = {
    urn: string;
    entity: Entity;
    /** The relationship is stored on the related term, not on the term whose page this is. */
    isIncoming: boolean;
    /** Both terms store it; only for a symmetric relationship, which is then listed once. */
    isMutual?: boolean;
    groupKey: TermRelationshipGroupKey;
};

export type TermRelationshipGroup = {
    key: TermRelationshipGroupKey;
    /** How many relationships of this type the term has in either direction, loaded or not. */
    count: number;
    /** Some of them are not loaded yet. */
    hasMore: boolean;
};

export function getItemId(item: RelatedTermItem): string {
    return `${item.groupKey}-${item.isIncoming ? 'in' : 'out'}-${item.urn}`;
}

/** What a relationship reads as from this term, e.g. "Contains", or "Contained by" when the other term stores it. */
export function getDirectionLabel(groupKey: string, isIncoming: boolean): string {
    const relationship = getRelationship(groupKey);
    if (!relationship) return groupKey;
    const key = isIncoming && !relationship.isSymmetric ? relationship.incoming : relationship.outgoing;
    return getRelatedTermTypeLabel(RelatedTermTypes[key]);
}

/** A group's pill label: both of its names when it reads differently from the other term. */
export function getGroupLabel(groupKey: string): string {
    const outgoing = getDirectionLabel(groupKey, false);
    const incoming = getDirectionLabel(groupKey, true);
    return outgoing === incoming ? outgoing : `${outgoing} / ${incoming}`;
}

function toItems(term: RelatedTermsTerm | null | undefined, key: RelatedTermKey) {
    return (relationshipGroup(term, key)?.relationships ?? []).flatMap((relationship) =>
        relationship?.entity ? [relationship.entity as Entity] : [],
    );
}

/** Groups a term's relationships by type, keeping only the types it has. */
export function toTermRelationships(term: RelatedTermsTerm | null | undefined): {
    groups: TermRelationshipGroup[];
    items: RelatedTermItem[];
} {
    const groups: TermRelationshipGroup[] = [];
    const items: RelatedTermItem[] = [];
    TERM_RELATIONSHIPS.forEach((relationship) => {
        const outgoing = relationshipGroup(term, relationship.outgoing);
        const incoming = relationshipGroup(term, relationship.incoming);
        const outgoingEntities = toItems(term, relationship.outgoing);
        const outgoingUrns = new Set(outgoingEntities.map((entity) => entity.urn));
        const incomingEntities = toItems(term, relationship.incoming);
        const mutualUrns = relationship.isSymmetric
            ? new Set(incomingEntities.filter((entity) => outgoingUrns.has(entity.urn)).map((entity) => entity.urn))
            : new Set<string>();

        outgoingEntities.forEach((entity) =>
            items.push({
                urn: entity.urn,
                entity,
                isIncoming: false,
                isMutual: mutualUrns.has(entity.urn) || undefined,
                groupKey: relationship.key,
            }),
        );
        incomingEntities
            .filter((entity) => !mutualUrns.has(entity.urn))
            .forEach((entity) => items.push({ urn: entity.urn, entity, isIncoming: true, groupKey: relationship.key }));

        const count = (outgoing?.total ?? 0) + (incoming?.total ?? 0) - mutualUrns.size;
        if (count > 0) {
            groups.push({
                key: relationship.key,
                count,
                hasMore:
                    outgoingEntities.length < (outgoing?.total ?? 0) ||
                    incomingEntities.length < (incoming?.total ?? 0),
            });
        }
    });
    return { groups, items };
}
