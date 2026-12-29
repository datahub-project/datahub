import * as QueryString from 'query-string';

import { resolveRuntimePath } from '@utils/runtimeBasePath';

export const INVITE_TOKEN_PARAM = 'invite_token';
export const RESET_TOKEN_PARAM = 'reset_token';

type UrlParts = { search: string; hash: string };

/**
 * Reads a sign-up or reset token from the URL. Links put the token in the fragment, which the
 * browser never sends to the server, so it stays out of proxy and access logs. Links issued before
 * that carry it in the query string, which is still read so they keep working.
 */
export function getAuthTokenFromUrl({ search, hash }: UrlParts, param: string): string | undefined {
    const fromFragment = new URLSearchParams(hash.replace(/^#/, '')).get(param);
    if (fromFragment) {
        return fromFragment;
    }
    const fromQuery = QueryString.parse(search, { arrayFormat: 'comma' })[param];
    return typeof fromQuery === 'string' ? fromQuery : undefined;
}

/** Builds an absolute link to `path` that carries `token` in the URL fragment. */
export function buildAuthTokenLink(baseUrl: string, path: string, param: string, token: string): string {
    return `${baseUrl}${resolveRuntimePath(path)}#${param}=${encodeURIComponent(token)}`;
}
