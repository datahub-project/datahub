import { describe, expect, it } from 'vitest';

import {
    buildOkfSourceUrl,
    getLatestOkfVerification,
    getOkfTableEntries,
    isInlineOkfValue,
    isOkfStale,
    parseOkfFrontmatter,
} from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';

const BUNDLE = { location: 'https://github.com/acme/knowledge', rootPath: '.', okfVersion: '0.2' };

describe('parseOkfFrontmatter', () => {
    it('parses a JSON object and ignores malformed or non-object input', () => {
        expect(parseOkfFrontmatter('{"audience":"analysts"}')).toEqual({ audience: 'analysts' });
        expect(parseOkfFrontmatter('not json')).toEqual({});
        expect(parseOkfFrontmatter('["a"]')).toEqual({});
        expect(parseOkfFrontmatter(null)).toEqual({});
    });
});

describe('getOkfTableEntries', () => {
    it('drops keys shown natively or elsewhere in the card and keeps the declared order', () => {
        const entries = getOkfTableEntries({
            id: 'guide:mau',
            type: 'Guide',
            title: 'MAU',
            description: 'd',
            status: 'stable',
            stale_after: '2026-01-01',
            verified: { by: 'human:alice' },
            owners: ['alice'],
            tags: ['metrics'],
            glossary_terms: [],
            audience: 'analysts',
            generated: { by: 'agent' },
        });
        expect(entries.map((entry) => entry.key)).toEqual(['id', 'audience', 'generated']);
    });
});

describe('isInlineOkfValue', () => {
    it('treats scalars and scalar lists as inline, objects and nested lists as block values', () => {
        expect(isInlineOkfValue('x')).toBe(true);
        expect(isInlineOkfValue(['a', 1])).toBe(true);
        expect(isInlineOkfValue({ by: 'x' })).toBe(false);
        expect(isInlineOkfValue([{ by: 'x' }])).toBe(false);
        expect(isInlineOkfValue({})).toBe(true);
    });
});

describe('isOkfStale', () => {
    it('is stale only once staleAfter has passed', () => {
        expect(isOkfStale(1000, 2000)).toBe(true);
        expect(isOkfStale(3000, 2000)).toBe(false);
        expect(isOkfStale(undefined, 2000)).toBe(false);
    });
});

describe('getLatestOkfVerification', () => {
    it('picks the stamp with the latest timestamp', () => {
        const latest = getLatestOkfVerification([
            { by: 'a', at: 10 },
            { by: 'b', at: 30 },
            { by: 'c' },
            { by: 'd', at: 20 },
        ]);
        expect(latest?.by).toBe('b');
        expect(getLatestOkfVerification([{ by: 'epoch', at: 0 }, { by: 'undated' }])?.by).toBe('epoch');
        expect(getLatestOkfVerification([])).toBeUndefined();
    });
});

describe('buildOkfSourceUrl', () => {
    it('builds a GitHub blob URL at the commit', () => {
        expect(buildOkfSourceUrl(BUNDLE, 'guides/mau', { commit: 'abc123', ref: 'main' })).toBe(
            'https://github.com/acme/knowledge/blob/abc123/guides/mau.md',
        );
    });

    it('builds a GitLab blob URL under the bundle root, falling back to the branch', () => {
        expect(
            buildOkfSourceUrl({ location: 'https://gitlab.com/group/sub/repo', rootPath: 'docs/kb' }, 'guides/mau', {
                ref: 'main',
            }),
        ).toBe('https://gitlab.com/group/sub/repo/-/blob/main/docs/kb/guides/mau.md');
    });

    it('does not double-encode an already encoded repository path', () => {
        expect(
            buildOkfSourceUrl({ ...BUNDLE, location: 'https://github.com/acme/my%20kb' }, 'a b', { commit: 'abc' }),
        ).toBe('https://github.com/acme/my%20kb/blob/abc/a%20b.md');
    });

    it('omits the link when it cannot be built safely', () => {
        expect(buildOkfSourceUrl(BUNDLE, 'guides/mau', null)).toBeUndefined();
        expect(buildOkfSourceUrl(BUNDLE, '../secrets', { commit: 'abc' })).toBeUndefined();
        expect(
            buildOkfSourceUrl({ ...BUNDLE, location: 'https://example.com/acme/kb' }, 'a', { commit: 'abc' }),
        ).toBeUndefined();
        expect(
            buildOkfSourceUrl({ ...BUNDLE, location: 'http://github.com/acme/kb' }, 'a', { commit: 'abc' }),
        ).toBeUndefined();
    });

    it.each([
        ['a lookalike host', { location: 'https://github.com.example.net/acme/kb' }],
        ['a host that only starts with github.', { location: 'https://github.example.com/acme/kb' }],
        ['a parent-directory root path', { rootPath: '../other' }],
        ['credentials in the location', { location: 'https://user@github.com/acme/kb' }],
        ['a query string', { location: 'https://github.com/acme/kb?x=1' }],
        ['a fragment', { location: 'https://github.com/acme/kb#top' }],
        ['a malformed percent-encoded repo path', { location: 'https://github.com/acme/%E0%A4%A' }],
    ])('omits the link for %s', (_label, override) => {
        expect(buildOkfSourceUrl({ ...BUNDLE, ...override }, 'a', { commit: 'abc' })).toBeUndefined();
    });
});
