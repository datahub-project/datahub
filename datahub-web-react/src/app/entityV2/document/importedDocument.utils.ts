import { Document, DocumentSourceType } from '@types';

// Imported documents are the ones a repository import (GitHub, GitLab, OKF bundles) keeps in sync.
// The importer writes them as NATIVE documents but stamps info.source with the file's externalUrl
// and externalId; hand-written documents carry neither. OKF concepts also carry okfProperties.raw.

const SHORT_COMMIT_LENGTH = 7;
// The importer stamps `<platform>_commit_sha`, e.g. github_commit_sha.
const COMMIT_SHA_PROPERTY_SUFFIX = '_commit_sha';

const KNOWN_HOST_LABELS: Record<string, string> = {
    'github.com': 'GitHub',
    'gitlab.com': 'GitLab',
};

export type ImportedDocumentSource = {
    /** Human label of the source system, e.g. "GitHub". */
    label: string;
    /** http(s) link to the file in the source system, when one is known. */
    url?: string;
    /** Short commit (or the ref) the document was read at, when known. */
    revision?: string;
};

function parseHttpUrl(url: string | null | undefined): URL | undefined {
    if (!url) return undefined;
    try {
        const parsed = new URL(url);
        return parsed.protocol === 'https:' || parsed.protocol === 'http:' ? parsed : undefined;
    } catch {
        return undefined;
    }
}

/** True for a NATIVE document that a repository import created and keeps overwriting. */
export function isImportedDocument(document: Document | null | undefined): boolean {
    if (!document) return false;
    const source = document.info?.source;
    if (source?.sourceType === DocumentSourceType.External) return false;
    return !!source?.externalUrl || !!source?.externalId || !!document.okfProperties?.raw;
}

/** "GitHub" / "GitLab" for the public hosts, the platform's name for others, else the host name. */
export function getSourceHostLabel(url: string | null | undefined, platformName?: string | null): string | undefined {
    const parsed = parseHttpUrl(url);
    const hostname = parsed?.hostname.toLowerCase().replace(/^www\./, '');
    if (hostname && KNOWN_HOST_LABELS[hostname]) return KNOWN_HOST_LABELS[hostname];
    if (platformName) return platformName;
    return hostname || undefined;
}

function getRevision(document: Document): string | undefined {
    const revision = document.okfProperties?.revision;
    if (revision?.commit) return revision.commit.slice(0, SHORT_COMMIT_LENGTH);
    const platform = document.platform?.name;
    const commitProperty = platform
        ? document.info?.customProperties?.find(
              (property) => property.key === `${platform}${COMMIT_SHA_PROPERTY_SUFFIX}`,
          )
        : undefined;
    if (commitProperty?.value) return commitProperty.value.slice(0, SHORT_COMMIT_LENGTH);
    return revision?.ref || undefined;
}

/** Where an imported document comes from, or undefined for documents that aren't imported. */
export function getImportedDocumentSource(document: Document | null | undefined): ImportedDocumentSource | undefined {
    if (!document || !isImportedDocument(document)) return undefined;
    const externalUrl = parseHttpUrl(document.info?.source?.externalUrl)?.toString();
    const platformName = document.platform?.properties?.displayName || document.platform?.name;
    const label =
        getSourceHostLabel(externalUrl || document.okfProperties?.bundle?.location, platformName) ||
        document.info?.source?.externalId ||
        undefined;
    return {
        label: label || '',
        url: externalUrl,
        revision: getRevision(document),
    };
}
