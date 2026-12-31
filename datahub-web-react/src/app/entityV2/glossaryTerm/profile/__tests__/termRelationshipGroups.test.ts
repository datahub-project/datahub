import { describe, expect, it } from 'vitest';

import { getDirectionLabel, getGroupLabel } from '@app/entityV2/glossaryTerm/profile/relationshipGroupDisplay';
import {
    ServerFacet,
    ServerRelationship,
    buildTermRelationshipGroups,
    toRelatedTermItems,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';

import { EntityType, RelationshipDirection } from '@types';

const OTHER = 'urn:li:glossaryTerm:other';
const THIRD = 'urn:li:glossaryTerm:third';
const OUT = RelationshipDirection.Outgoing;
const IN = RelationshipDirection.Incoming;

const facet = (...aggregations: ServerFacet['aggregations']): ServerFacet => ({
    field: 'relationshipType',
    aggregations,
});

const relationship = (relationshipType: string, direction: RelationshipDirection, urn: string) =>
    ({ relationshipType, direction, entity: { urn, type: EntityType.GlossaryTerm } }) as ServerRelationship;

const groups = buildTermRelationshipGroups([
    facet(
        { value: 'HasA', count: 5 },
        { value: 'IsSynonymOf', count: 3 },
        { value: 'TranslatesTo', count: 2 },
        { value: 'Gone', count: 1 },
    ),
]);

describe('buildTermRelationshipGroups', () => {
    it('makes one group per relationship type, in the order the server counts them', () => {
        expect(groups.map(({ key, count }) => [key, count])).toEqual([
            ['HasA', 5],
            ['IsSynonymOf', 3],
            ['TranslatesTo', 2],
            ['Gone', 1],
        ]);
    });

    it('labels a group with both of its names when it reads differently from the other side', () => {
        expect(groups.map(getGroupLabel)).toEqual([
            'Contains / Contained by',
            'Synonyms',
            'Translates to / Translated from',
            'Gone',
        ]);
        expect(getDirectionLabel(groups[0], true)).toBe('Contained by');
        expect(getDirectionLabel(groups[2], false)).toBe('Translates to');
    });
});

describe('toRelatedTermItems', () => {
    it('puts each relationship under its type, marking the ones stored on the other term', () => {
        const items = toRelatedTermItems(
            [relationship('HasA', OUT, OTHER), relationship('TranslatesTo', IN, THIRD)],
            groups,
        );

        expect(items.map(({ urn, groupKey, isIncoming }) => [urn, groupKey, isIncoming])).toEqual([
            [OTHER, 'HasA', false],
            [THIRD, 'TranslatesTo', true],
        ]);
    });

    it('lists a term once in an undirected group, and once per direction in a directed one', () => {
        const items = toRelatedTermItems(
            [
                relationship('IsSynonymOf', OUT, OTHER),
                relationship('IsSynonymOf', IN, OTHER),
                relationship('TranslatesTo', OUT, OTHER),
                relationship('TranslatesTo', IN, OTHER),
                relationship('Unknown', OUT, THIRD),
            ],
            groups,
        );

        expect(items.map(({ groupKey, isIncoming }) => [groupKey, isIncoming])).toEqual([
            ['IsSynonymOf', false],
            ['TranslatesTo', false],
            ['TranslatesTo', true],
        ]);
    });
});
