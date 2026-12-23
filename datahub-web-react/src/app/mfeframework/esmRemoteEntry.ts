/** A malformed allowlist disables all external ESM entries. Local entries remain available. */
export function parseTrustedEsmOrigins(value: unknown): Set<string> {
    const origins = new Set<string>();
    if (value === undefined) return origins;
    try {
        if (!Array.isArray(value)) throw new Error();
        value.forEach((origin) => {
            if (typeof origin !== 'string' || !/^https:\/\/[^/\\?#@*\s]+\/?$/i.test(origin)) throw new Error();
            origins.add(new URL(origin).origin);
        });
        return origins;
    } catch {
        console.error('[MFE Loader] trustedEsmOrigins must be a list of exact HTTPS origins');
        return new Set();
    }
}

export function resolveEsmRemoteEntry(entry: string, deploymentBase: URL, trustedOrigins: Set<string>): string {
    const url = new URL(entry, deploymentBase);
    const trustedExternal = /^https:\/\/[^/\\?#@\s]+(?:[/?#]|$)/i.test(entry) && trustedOrigins.has(url.origin);
    if (
        typeof entry !== 'string' ||
        !entry.trim() ||
        !['https:', 'http:'].includes(url.protocol) ||
        url.username ||
        url.password ||
        (url.origin !== deploymentBase.origin && !trustedExternal)
    ) {
        throw new Error('Untrusted ESM entry URL');
    }
    return url.href;
}
