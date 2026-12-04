import { OkfBundle, OkfRevision, OkfStamp } from '@types';

export type OkfValue = string | number | boolean | null | OkfValue[] | { [key: string]: OkfValue };

export type OkfFrontmatterEntry = {
    key: string;
    value: OkfValue;
};

/**
 * Frontmatter keys the document page already shows elsewhere: mapped to native fields (title, subtype,
 * owners, tags, glossary terms) or rendered by the card itself (pills, description).
 */
export const OKF_KEYS_SHOWN_ELSEWHERE = new Set([
    'title',
    'type',
    'owners',
    'tags',
    'glossary_terms',
    'status',
    'stale_after',
    'verified',
    'description',
]);

/** The status OKF assumes when a concept declares none. */
export const OKF_DEFAULT_STATUS = 'stable';

const SHORT_COMMIT_LENGTH = 7;

export function isPlainObject(value: unknown): value is Record<string, OkfValue> {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** Parses the `frontmatter` JSON served by GraphQL. Returns an empty object for missing or malformed input. */
export function parseOkfFrontmatter(frontmatter?: string | null): Record<string, OkfValue> {
    if (!frontmatter) return {};
    try {
        const parsed = JSON.parse(frontmatter);
        return isPlainObject(parsed) ? parsed : {};
    } catch {
        return {};
    }
}

/** The frontmatter keys to list in the card's table, in their declared order. */
export function getOkfTableEntries(frontmatter: Record<string, OkfValue>): OkfFrontmatterEntry[] {
    return Object.entries(frontmatter)
        .filter(([key]) => !OKF_KEYS_SHOWN_ELSEWHERE.has(key))
        .map(([key, value]) => ({ key, value }));
}

export function formatOkfScalar(value: OkfValue): string {
    if (value === null) return '—';
    if (Array.isArray(value) && value.length === 0) return '—';
    if (isPlainObject(value) && Object.keys(value).length === 0) return '—';
    if (Array.isArray(value)) return value.map(formatOkfScalar).join(', ');
    if (isPlainObject(value)) return JSON.stringify(value);
    return String(value);
}

const DATE_ONLY = /^(\d{4})-(\d{2})-(\d{2})$/;

/** Parses an OKF timestamp: a date-only value (`2026-06-30`, start of that day in UTC) or a full date-time. */
export function parseOkfTimestamp(value: OkfValue | undefined): number | undefined {
    if (typeof value !== 'string') return undefined;
    const text = value.trim();
    const dateOnly = DATE_ONLY.exec(text);
    if (dateOnly) {
        const [year, month, day] = dateOnly.slice(1).map(Number);
        const time = Date.UTC(year, month - 1, day);
        const date = new Date(time);
        // Reject impossible dates such as 2026-02-30, which Date.UTC would roll over.
        const valid = date.getUTCFullYear() === year && date.getUTCMonth() === month - 1 && date.getUTCDate() === day;
        return valid ? time : undefined;
    }
    if (!text.includes('T')) return undefined;
    const time = Date.parse(text);
    return Number.isNaN(time) ? undefined : time;
}

export type OkfStaleness =
    | { state: 'fresh' }
    | { state: 'stale'; staleAfter: number }
    | { state: 'unreadable'; rawValue: string };

/**
 * Whether the concept is past its `stale_after`. A value that is present but can't be read counts as stale,
 * never fresh, so a typo can't hide an expired concept.
 */
export function getOkfStaleness(
    staleAfter: number | null | undefined,
    frontmatter: Record<string, OkfValue>,
    now: number = Date.now(),
): OkfStaleness {
    const declared = frontmatter.stale_after;
    let time = staleAfter ?? undefined;
    if (time === undefined && declared !== undefined && declared !== null) {
        time = parseOkfTimestamp(declared);
        if (time === undefined) {
            return {
                state: 'unreadable',
                rawValue: typeof declared === 'string' ? declared : JSON.stringify(declared),
            };
        }
    }
    if (time === undefined || time > now) return { state: 'fresh' };
    return { state: 'stale', staleAfter: time };
}

export type OkfVerification = {
    stamp: OkfStamp & { at: number };
    /** False when the content was generated again after this verification. */
    current: boolean;
};

/**
 * The latest verification that names who verified and when; events missing either are ignored. It is current
 * unless the content was generated after it.
 */
export function getOkfVerification(
    verified: OkfStamp[] | null | undefined,
    generatedAt?: number | null,
): OkfVerification | undefined {
    const valid = (verified ?? []).filter(
        (stamp): stamp is OkfStamp & { at: number } =>
            !!stamp.by?.trim() && stamp.at !== null && stamp.at !== undefined,
    );
    if (!valid.length) return undefined;
    const latest = valid.reduce((best, stamp) => (stamp.at >= best.at ? stamp : best));
    const current = generatedAt === null || generatedAt === undefined || latest.at >= generatedAt;
    return { stamp: latest, current };
}

const ACTOR_PREFIX = /^(human|agent|user|bot):/i;

/** OKF actors look like `human:alice`; show just the name. */
export function getOkfActorName(actor: string): string {
    return actor.trim().replace(ACTOR_PREFIX, '').trim() || actor;
}

const NON_PERSON_PREFIX = /^(agent|bot):/i;

/**
 * The DataHub user urn an OKF actor would have: `human:alice` → `urn:li:corpuser:alice`. Agents and bots are
 * never DataHub users, so they get none.
 */
export function getOkfActorUserUrn(actor: string): string | undefined {
    if (NON_PERSON_PREFIX.test(actor.trim())) return undefined;
    const name = getOkfActorName(actor);
    return name ? `urn:li:corpuser:${name}` : undefined;
}

/** Title-cases a frontmatter key or enum value: `depends_on` → `Depends On`, `stable` → `Stable`. */
export function toOkfTitleCase(value: string): string {
    return value
        .replace(/([a-z0-9])([A-Z])/g, '$1 $2')
        .replace(/[_-]+/g, ' ')
        .trim()
        .replace(/\s+/g, ' ')
        .replace(/\b\w/g, (char) => char.toUpperCase());
}

/**
 * Flattens nested objects into one level of rows labelled with their path (`generated.at` → `Generated At`),
 * so the table keeps a single key column instead of indenting each level.
 */
export function flattenOkfEntries(entries: OkfFrontmatterEntry[], prefix?: string): OkfFrontmatterEntry[] {
    return entries.flatMap(({ key, value }) => {
        const path = prefix ? `${prefix} ${key}` : key;
        if (isPlainObject(value) && Object.keys(value).length > 0) {
            return flattenOkfEntries(
                Object.entries(value).map(([nestedKey, nested]) => ({ key: nestedKey, value: nested })),
                path,
            );
        }
        return [{ key: path, value }];
    });
}

export function shortenCommit(commit?: string | null): string | undefined {
    return commit ? commit.slice(0, SHORT_COMMIT_LENGTH) : undefined;
}

type GitHost = 'github' | 'gitlab';

// Exact hosts only: a prefix match would also accept lookalikes such as github.com.example.net.
// Self-hosted GitHub Enterprise / GitLab instances get no View source link.
const GIT_HOSTS: Record<string, GitHost> = {
    'github.com': 'github',
    'gitlab.com': 'gitlab',
};

function detectGitHost(hostname: string): GitHost | undefined {
    const host = hostname.toLowerCase();
    return Object.prototype.hasOwnProperty.call(GIT_HOSTS, host) ? GIT_HOSTS[host] : undefined;
}

function toPathSegments(path: string, decode = false): string[] | undefined {
    let segments = path.split('/').filter((segment) => segment !== '' && segment !== '.');
    if (decode) {
        // URL.pathname is already percent-encoded; decode so the segments are not encoded twice.
        try {
            segments = segments.map(decodeURIComponent);
        } catch {
            return undefined;
        }
    }
    if (segments.some((segment) => segment === '..')) return undefined;
    return segments;
}

/**
 * Link to the concept's file on its git host: bundle location + rootPath + conceptId + ".md", at the
 * revision's commit (or branch when no commit is known). Only built for https github.com / gitlab.com locations
 * with clean paths; returns undefined whenever a safe URL can't be built.
 */
export function buildOkfSourceUrl(
    bundle?: OkfBundle | null,
    conceptId?: string | null,
    revision?: OkfRevision | null,
): string | undefined {
    const ref = revision?.commit || revision?.ref;
    if (!bundle?.location || !conceptId || !ref) return undefined;

    let location: URL;
    try {
        location = new URL(bundle.location);
    } catch {
        return undefined;
    }
    if (location.protocol !== 'https:' || location.search || location.hash || location.username) return undefined;

    const host = detectGitHost(location.hostname);
    const repoSegments = toPathSegments(location.pathname, true);
    const rootSegments = toPathSegments(bundle.rootPath || '.');
    const conceptSegments = toPathSegments(conceptId);
    if (!host || !repoSegments || repoSegments.length < 2 || !rootSegments || !conceptSegments?.length) {
        return undefined;
    }

    const filePath = [...rootSegments, ...conceptSegments]
        .map((segment, index, all) => encodeURIComponent(index === all.length - 1 ? `${segment}.md` : segment))
        .join('/');
    const repoPath = repoSegments.map(encodeURIComponent).join('/');
    const blob = host === 'gitlab' ? '-/blob' : 'blob';
    return `${location.origin}/${repoPath}/${blob}/${encodeURIComponent(ref)}/${filePath}`;
}
