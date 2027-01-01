import { describe, expect, it } from 'vitest';

import {
    getImportedDocumentSource,
    getSourceHostLabel,
    isImportedDocument,
} from '@app/entityV2/document/importedDocument.utils';

import { Document, DocumentSourceType } from '@types';

const GITHUB_URL = 'https://github.com/acme/handbook/blob/main/docs/onboarding.md';
const UNSAFE_URL = ['javascript', 'alert(1)'].join(':');

function makeDocument(overrides: Record<string, unknown> = {}, info: Record<string, unknown> = {}): Document {
    return {
        urn: 'urn:li:document:test',
        info: { title: 'Doc', contents: { text: '' }, ...info },
        ...overrides,
    } as unknown as Document;
}

describe('isImportedDocument', () => {
    it('treats a NATIVE document with an external URL as imported', () => {
        const document = makeDocument(
            {},
            { source: { sourceType: DocumentSourceType.Native, externalUrl: GITHUB_URL } },
        );
        expect(isImportedDocument(document)).toBe(true);
    });

    it('treats an OKF concept as imported even without info.source', () => {
        expect(isImportedDocument(makeDocument({ okfProperties: { raw: 'title: x' } }))).toBe(true);
    });

    it('does not treat hand-written or EXTERNAL documents as imported', () => {
        expect(isImportedDocument(makeDocument({}, { source: { sourceType: DocumentSourceType.Native } }))).toBe(false);
        expect(isImportedDocument(makeDocument())).toBe(false);
        // An okfProperties without raw means "no longer an OKF concept".
        expect(isImportedDocument(makeDocument({ okfProperties: { raw: null } }))).toBe(false);
        const external = makeDocument(
            {},
            { source: { sourceType: DocumentSourceType.External, externalUrl: GITHUB_URL } },
        );
        expect(isImportedDocument(external)).toBe(false);
    });
});

describe('getSourceHostLabel', () => {
    it('names the public hosts', () => {
        expect(getSourceHostLabel(GITHUB_URL)).toBe('GitHub');
        expect(getSourceHostLabel('https://gitlab.com/acme/handbook/-/blob/main/a.md')).toBe('GitLab');
    });

    it('falls back to the platform name, then the host name', () => {
        expect(getSourceHostLabel('https://git.example.com/a.md', 'GitLab')).toBe('GitLab');
        expect(getSourceHostLabel('https://git.example.com/a.md')).toBe('git.example.com');
        expect(getSourceHostLabel(UNSAFE_URL)).toBeUndefined();
    });
});

describe('getImportedDocumentSource', () => {
    it('uses the OKF commit, shortened', () => {
        const document = makeDocument(
            { okfProperties: { raw: 'x', revision: { ref: 'main', commit: '0123456789abcdef' } } },
            { source: { sourceType: DocumentSourceType.Native, externalUrl: GITHUB_URL } },
        );
        expect(getImportedDocumentSource(document)).toEqual({ label: 'GitHub', url: GITHUB_URL, revision: '0123456' });
    });

    it('falls back to the commit_sha custom property for non-OKF imports', () => {
        const document = makeDocument(
            { platform: { name: 'github' } },
            {
                source: { sourceType: DocumentSourceType.Native, externalUrl: GITHUB_URL },
                customProperties: [
                    { key: 'other_commit_sha', value: '1111111111111111' },
                    { key: 'github_commit_sha', value: 'fedcba9876543210' },
                ],
            },
        );
        expect(getImportedDocumentSource(document)?.revision).toBe('fedcba9');
    });

    it('drops non-http source URLs and labels from the OKF bundle location', () => {
        const document = makeDocument(
            { okfProperties: { raw: 'x', bundle: { location: 'https://gitlab.com/acme/kb' } } },
            { source: { sourceType: DocumentSourceType.Native, externalUrl: UNSAFE_URL } },
        );
        expect(getImportedDocumentSource(document)).toEqual({ label: 'GitLab', url: undefined, revision: undefined });
    });

    it('returns undefined for hand-written documents', () => {
        expect(getImportedDocumentSource(makeDocument())).toBeUndefined();
    });
});
