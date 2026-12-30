import { describe, expect, it } from 'vitest';

import {
    getDirectionLabel,
    getGroupLabel,
    toTermRelationships,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';

import { EntityType } from '@types';

const term = (id: string) => ({ urn: `urn:li:glossaryTerm:${id}`, type: EntityType.GlossaryTerm });
const page = (ids: string[], total = ids.length) => ({
    total,
    relationships: ids.map((id) => ({ entity: term(id) })),
});

describe('toTermRelationships', () => {
    it('groups both directions of a type and keeps only the types the term has', () => {
        const { groups, items } = toTermRelationships({
            urn: 'urn:li:glossaryTerm:this',
            hasRelatedTerms: page(['zip']),
            containedBy: page(['address']),
            isRelatedTerms: page([]),
        } as any);

        expect(groups).toEqual([{ key: 'HasA', count: 2, hasMore: false }]);
        expect(items.map((item) => [item.urn, item.isIncoming])).toEqual([
            ['urn:li:glossaryTerm:zip', false],
            ['urn:li:glossaryTerm:address', true],
        ]);
    });

    it('lists a Related to pair stored on both terms once, as mutual', () => {
        const { groups, items } = toTermRelationships({
            urn: 'urn:li:glossaryTerm:this',
            relatedTerms: page(['profit', 'margin']),
            relatedTermsIncoming: page(['profit']),
        } as any);

        expect(groups).toEqual([{ key: 'IsRelatedTo', count: 2, hasMore: false }]);
        expect(items).toHaveLength(2);
        expect(items[0]).toMatchObject({ urn: 'urn:li:glossaryTerm:profit', isIncoming: false, isMutual: true });
    });

    it('lists a synonym pair stored on both terms once, and translations by direction', () => {
        const { groups, items } = toTermRelationships({
            urn: 'urn:li:glossaryTerm:this',
            synonymOf: page(['turnover']),
            synonymWith: page(['turnover']),
            translatesTo: page(['umsatz']),
            translatedFrom: page(['ingresos']),
        } as any);

        expect(groups).toEqual([
            { key: 'IsSynonymOf', count: 1, hasMore: false },
            { key: 'TranslatesTo', count: 2, hasMore: false },
        ]);
        expect(items.map((item) => [item.urn.split(':').pop(), item.isIncoming])).toEqual([
            ['turnover', false],
            ['umsatz', false],
            ['ingresos', true],
        ]);
    });

    it('counts unloaded relationships and says more can be loaded', () => {
        const { groups } = toTermRelationships({
            urn: 'urn:li:glossaryTerm:this',
            hasValue: page(['red', 'green'], 25),
        } as any);

        expect(groups).toEqual([{ key: 'HasValue', count: 25, hasMore: true }]);
    });
});

describe('relationship labels', () => {
    it('names each direction, and both on the pill when they differ', () => {
        expect(getDirectionLabel('HasValue', false)).toBe('Valid values');
        expect(getDirectionLabel('HasValue', true)).toBe('Valid value for');
        expect(getGroupLabel('IsA')).toBe('Inherits / Inherited by');
        expect(getGroupLabel('IsRelatedTo')).toBe('Related to');
        expect(getGroupLabel('IsAntonymOf')).toBe('Antonyms');
        expect(getGroupLabel('TranslatesTo')).toBe('Translates to / Translated from');
    });
});
