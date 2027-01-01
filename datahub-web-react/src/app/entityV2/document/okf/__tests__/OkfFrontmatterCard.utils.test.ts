import { describe, expect, it } from 'vitest';

import {
    buildOkfSourceUrl,
    flattenOkfEntries,
    formatOkfDate,
    getOkfActorName,
    getOkfActorUserUrn,
    getOkfReferenceCandidates,
    getOkfReferenceKind,
    getOkfStaleness,
    getOkfTableEntries,
    getOkfVerification,
    isOkfActorKey,
    isOkfPerson,
    parseOkfFrontmatter,
    parseOkfTimestamp,
    toOkfTitleCase,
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

describe('parseOkfTimestamp', () => {
    it('reads date-only values as the start of that UTC day, and full date-times', () => {
        expect(parseOkfTimestamp('2026-06-30')).toBe(Date.UTC(2026, 5, 30));
        expect(parseOkfTimestamp('2026-06-30T12:00:00Z')).toBe(Date.UTC(2026, 5, 30, 12));
    });

    it('rejects values it cannot read', () => {
        expect(parseOkfTimestamp('2026-02-30')).toBeUndefined();
        expect(parseOkfTimestamp('next quarter')).toBeUndefined();
        expect(parseOkfTimestamp('06/30/2026')).toBeUndefined();
        expect(parseOkfTimestamp(20260630)).toBeUndefined();
    });

    it('treats only ISO 8601 date-times as dates, so text with a "T" stays text', () => {
        expect(parseOkfTimestamp('Tier 2')).toBeUndefined();
        expect(parseOkfTimestamp('Terraform 1.5')).toBeUndefined();
        expect(parseOkfTimestamp('2026-06-30T25:00')).toBeUndefined();
        expect(parseOkfTimestamp('2026-06-30T12:00:00+02:00')).toBe(Date.UTC(2026, 5, 30, 10));
    });
});

describe('formatOkfDate', () => {
    it('shows a date-only value as the day written, in any timezone', () => {
        const written = new Date(Date.UTC(2026, 5, 30)).toLocaleDateString(undefined, { timeZone: 'UTC' });
        expect(formatOkfDate(Date.UTC(2026, 5, 30))).toBe(written);
    });
});

describe('getOkfStaleness', () => {
    const NOW = Date.UTC(2026, 6, 1);

    it('uses the stored staleAfter when there is one', () => {
        expect(getOkfStaleness(NOW - 1, {}, NOW)).toEqual({ state: 'stale', staleAfter: NOW - 1 });
        expect(getOkfStaleness(NOW + 1, {}, NOW)).toEqual({ state: 'fresh' });
    });

    it('falls back to a date-only stale_after from the frontmatter', () => {
        expect(getOkfStaleness(null, { stale_after: '2026-06-30' }, NOW)).toEqual({
            state: 'stale',
            staleAfter: Date.UTC(2026, 5, 30),
        });
        expect(getOkfStaleness(null, { stale_after: '2026-07-02' }, NOW)).toEqual({ state: 'fresh' });
    });

    it('treats an unreadable stale_after as stale, never fresh', () => {
        expect(getOkfStaleness(null, { stale_after: 'soon' }, NOW)).toEqual({ state: 'unreadable', rawValue: 'soon' });
    });

    it('is fresh when no stale_after is declared', () => {
        expect(getOkfStaleness(null, {}, NOW)).toEqual({ state: 'fresh' });
    });
});

describe('getOkfVerification', () => {
    it('picks the latest verification that has both by and at, ignoring incomplete events', () => {
        const result = getOkfVerification([
            { by: 'a', at: 10 },
            { by: 'b', at: 30 },
            { by: 'undated' },
            { by: '', at: 99 },
            { by: 'epoch', at: 0 },
        ]);
        expect(result).toEqual({ stamp: { by: 'b', at: 30 }, current: true });
        expect(getOkfVerification([{ by: 'undated' }])).toBeUndefined();
        expect(getOkfVerification([])).toBeUndefined();
    });

    it('is current only when it is not older than the last generation', () => {
        expect(getOkfVerification([{ by: 'a', at: 20 }], 20)?.current).toBe(true);
        expect(getOkfVerification([{ by: 'a', at: 20 }], 25)?.current).toBe(false);
        expect(getOkfVerification([{ by: 'a', at: 20 }], null)?.current).toBe(true);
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

describe('toOkfTitleCase', () => {
    it('turns snake_case, kebab-case and camelCase keys into title case', () => {
        expect(toOkfTitleCase('depends_on')).toBe('Depends On');
        expect(toOkfTitleCase('stale-after')).toBe('Stale After');
        expect(toOkfTitleCase('okfVersion')).toBe('Okf Version');
        expect(toOkfTitleCase('stable')).toBe('Stable');
    });
});

describe('getOkfActorName', () => {
    it('drops the actor kind prefix', () => {
        expect(getOkfActorName('human:alice')).toBe('alice');
        expect(getOkfActorName('agent:reference_agent/model')).toBe('reference_agent/model');
        expect(getOkfActorName('Alice Smith')).toBe('Alice Smith');
    });
});

describe('flattenOkfEntries', () => {
    it('labels nested values with their path so the table keeps one key column', () => {
        expect(
            flattenOkfEntries([
                { key: 'audience', value: 'analysts' },
                { key: 'generated', value: { by: 'agent', review: { at: '2026-06-01' } } },
            ]),
        ).toEqual([
            { key: 'audience', value: 'analysts' },
            { key: 'generated by', value: 'agent' },
            { key: 'generated review at', value: '2026-06-01' },
        ]);
    });
});

describe('getOkfActorUserUrn', () => {
    it('maps people to a DataHub user urn and skips agents', () => {
        expect(getOkfActorUserUrn('human:alice')).toBe('urn:li:corpuser:alice');
        expect(getOkfActorUserUrn('bob@example.com')).toBe('urn:li:corpuser:bob@example.com');
        expect(getOkfActorUserUrn('agent:reference_agent/model')).toBeUndefined();
        expect(getOkfActorUserUrn('process:nightly')).toBeUndefined();
    });
});

describe('getOkfReferenceKind', () => {
    it('recognises URLs, urns and OKF references, but not people or plain words', () => {
        expect(getOkfReferenceKind('https://example.com/a')).toBe('url');
        expect(getOkfReferenceKind('urn:li:document:abc')).toBe('urn');
        expect(getOkfReferenceKind('metric:net-revenue')).toBe('okf');
        expect(getOkfReferenceKind('metrics/net-revenue')).toBe('okf');
        expect(getOkfReferenceKind('human:alice')).toBeUndefined();
        expect(getOkfReferenceKind('net revenue')).toBeUndefined();
    });
});

describe('getOkfReferenceCandidates', () => {
    it('collects OKF references from nested values once each', () => {
        expect(
            getOkfReferenceCandidates([
                { key: 'related', value: ['metric:a', 'metric:a', 'plain words'] },
                { key: 'examples', value: [{ doc: 'guides/b', url: 'https://example.com' }] },
                { key: 'generated', value: { by: 'process:nightly' } },
            ]),
        ).toEqual(['metric:a', 'guides/b']);
    });
});

describe('isOkfPerson', () => {
    it('treats human: and bare names as people, and any other prefix as a system', () => {
        expect(isOkfPerson('human:alice')).toBe(true);
        expect(isOkfPerson('alice@example.com')).toBe(true);
        expect(isOkfPerson('process:nightly')).toBe(false);
        expect(isOkfPerson('agent:reference_agent/model')).toBe(false);
    });
});

describe('isOkfActorKey', () => {
    it('matches by fields, including flattened ones', () => {
        expect(isOkfActorKey('by')).toBe(true);
        expect(isOkfActorKey('generated by')).toBe(true);
        expect(isOkfActorKey('superseded_by')).toBe(false);
        expect(isOkfActorKey('audience')).toBe(false);
    });
});
