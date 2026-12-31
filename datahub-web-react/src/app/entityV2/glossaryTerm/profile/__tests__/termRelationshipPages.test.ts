import { describe, expect, it } from 'vitest';

import {
    pageVariables,
    pagesWithMore,
    toServerResults,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipPages';

import { EntityType, RelationshipDirection } from '@types';

const term = (id: string) => ({ entity: { urn: `urn:li:glossaryTerm:${id}`, type: EntityType.GlossaryTerm } });
const page = (ids: string[], total = ids.length) => ({ total, relationships: ids.map(term) });

const TERM = {
    urn: 'urn:li:glossaryTerm:current',
    hasRelatedTerms: page(['zip']),
    containedBy: page(['address']),
    synonymOf: page(['turnover'], 3),
    synonymWith: page(['turnover', 'sales'], 25),
} as unknown as Parameters<typeof toServerResults>[0];

describe('toServerResults', () => {
    it('lists each relationship with its type and direction, and counts each type over both directions', () => {
        const { relationships, facets } = toServerResults(TERM);

        expect(
            relationships.map(({ relationshipType, direction, entity }) => [relationshipType, direction, entity.urn]),
        ).toEqual([
            ['HasA', RelationshipDirection.Outgoing, 'urn:li:glossaryTerm:zip'],
            ['HasA', RelationshipDirection.Incoming, 'urn:li:glossaryTerm:address'],
            ['IsSynonymOf', RelationshipDirection.Outgoing, 'urn:li:glossaryTerm:turnover'],
            ['IsSynonymOf', RelationshipDirection.Incoming, 'urn:li:glossaryTerm:turnover'],
            ['IsSynonymOf', RelationshipDirection.Incoming, 'urn:li:glossaryTerm:sales'],
        ]);
        expect(facets[0].aggregations).toEqual([
            { value: 'IsSynonymOf', count: 28 },
            { value: 'HasA', count: 2 },
        ]);
    });
});

describe('pagesWithMore', () => {
    it('names the pages of the given types that have more to load', () => {
        expect(pagesWithMore(TERM, ['IsSynonymOf', 'HasA'])).toEqual(['synonymOf', 'synonymWith']);
        expect(pagesWithMore(TERM, ['HasA'])).toEqual([]);
    });
});

describe('pageVariables', () => {
    it('asks for a first page of each type and direction, and more of those loaded further', () => {
        const variables = pageVariables('urn:li:glossaryTerm:current', { synonymWith: 40 });

        expect(variables).toMatchObject({ synonymWithCount: 40, synonymOfCount: 20, hasValueCount: 20 });
    });
});
