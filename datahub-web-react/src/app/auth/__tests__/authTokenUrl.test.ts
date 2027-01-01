import { describe, expect, it } from 'vitest';

import { INVITE_TOKEN_PARAM, RESET_TOKEN_PARAM, buildAuthTokenLink, getAuthTokenFromUrl } from '@app/auth/authTokenUrl';

describe('getAuthTokenFromUrl', () => {
    it('reads the token from the fragment', () => {
        expect(getAuthTokenFromUrl({ search: '', hash: '#invite_token=abc' }, INVITE_TOKEN_PARAM)).toBe('abc');
    });

    it('falls back to the query string for links issued before the fragment', () => {
        expect(getAuthTokenFromUrl({ search: '?reset_token=old', hash: '' }, RESET_TOKEN_PARAM)).toBe('old');
    });

    it('prefers the fragment when both are present', () => {
        expect(
            getAuthTokenFromUrl({ search: '?invite_token=query', hash: '#invite_token=fragment' }, INVITE_TOKEN_PARAM),
        ).toBe('fragment');
    });

    it('returns undefined when the token is absent', () => {
        expect(getAuthTokenFromUrl({ search: '?redirect_on_sso=true', hash: '' }, INVITE_TOKEN_PARAM)).toBeUndefined();
    });
});

describe('buildAuthTokenLink', () => {
    it('puts the token in the fragment, not the query string', () => {
        const link = buildAuthTokenLink('https://datahub.example.com', '/signup', INVITE_TOKEN_PARAM, 'abc');
        expect(link).toBe('https://datahub.example.com/signup#invite_token=abc');

        const url = new URL(link);
        expect(url.search).toBe('');
        expect(getAuthTokenFromUrl(url, INVITE_TOKEN_PARAM)).toBe('abc');
    });
});
