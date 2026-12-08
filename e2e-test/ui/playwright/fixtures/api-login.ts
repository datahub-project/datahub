/**
 * Login over HTTP for the Docker-free lane.
 *
 * On the Docker-free stack the page after the login redirect never reaches `networkidle`, so
 * LoginPage.login times out and every fixture that logs in through the UI fails. With
 * PLAYWRIGHT_API_LOGIN=1 the fixtures post the credentials to /logIn instead, the way the pytest
 * smoke tests log in, and build the browser state from the cookies that call sets. The Docker
 * lane leaves the flag unset and keeps logging in through the login page.
 *
 * DATAHUB_GMS_TOKEN, when set, is used as the admin's GMS token, so a run reuses the token the
 * stack minted at boot instead of minting one per run.
 */

import type { APIRequest, APIRequestContext } from '@playwright/test';
import { users, type UserCredentials } from '../data/users';
import { DATAHUB_GRAPHQL_PATH } from '../utils/constants';
import { writeJsonAtomic } from '../helpers/seeder-utils';

/** Set in the state file because no page loads during an API login. */
const ONBOARDING_SKIPS = [
  { name: 'skipWelcomeModal', value: 'true' },
  { name: 'skipOnboardingTour', value: 'true' },
];

export function apiLoginEnabled(): boolean {
  return process.env.PLAYWRIGHT_API_LOGIN === '1';
}

/** Returns a request context carrying the session cookies of `user`. The caller disposes it. */
async function apiLogin(request: APIRequest, baseURL: string, user: UserCredentials): Promise<APIRequestContext> {
  const ctx = await request.newContext({ baseURL });
  const resp = await ctx.post('/logIn', { data: { username: user.username, password: user.password } });
  if (!resp.ok()) {
    await ctx.dispose();
    throw new Error(`POST /logIn as '${user.username}' failed: ${resp.status()} ${await resp.text()}`);
  }
  return ctx;
}

/** Writes a Playwright storageState file for `user`, the same shape the UI login saves. */
export async function writeApiLoginState(
  request: APIRequest,
  baseURL: string,
  user: UserCredentials,
  stateFile: string,
): Promise<void> {
  const ctx = await apiLogin(request, baseURL, user);
  try {
    const state = await ctx.storageState();
    writeJsonAtomic(stateFile, {
      ...state,
      origins: [{ origin: new URL(baseURL).origin, localStorage: ONBOARDING_SKIPS }],
    });
  } finally {
    await ctx.dispose();
  }
}

/** Writes the GMS token file for `user` and returns the token. */
export async function writeApiGmsToken(
  request: APIRequest,
  baseURL: string,
  user: UserCredentials,
  tokenFile: string,
): Promise<string> {
  const provided = process.env.DATAHUB_GMS_TOKEN;
  if (provided && user.username === users.admin.username) {
    writeJsonAtomic(tokenFile, { token: provided, actorUrn: `urn:li:corpuser:${user.username}` });
    return provided;
  }

  const ctx = await apiLogin(request, baseURL, user);
  try {
    const actorUrn = (await ctx.storageState()).cookies.find((c) => c.name === 'actor')?.value;
    if (!actorUrn) throw new Error(`'actor' cookie not set by /logIn for '${user.username}'`);
    const resp = await ctx.post(DATAHUB_GRAPHQL_PATH, {
      data: {
        query: `mutation createAccessToken($input: CreateAccessTokenInput!) {
          createAccessToken(input: $input) { accessToken metadata { id } }
        }`,
        variables: {
          input: {
            type: 'PERSONAL',
            actorUrn,
            duration: 'ONE_DAY',
            name: `Playwright Test Token — ${user.username}`,
          },
        },
      },
    });
    if (!resp.ok()) throw new Error(`createAccessToken failed: ${resp.status()}`);
    const body = (await resp.json()) as {
      data?: { createAccessToken?: { accessToken?: string; metadata?: { id?: string } } };
    };
    const token = body.data?.createAccessToken?.accessToken;
    if (!token) throw new Error('Empty access token in response');
    writeJsonAtomic(tokenFile, { token, tokenId: body.data?.createAccessToken?.metadata?.id, actorUrn });
    return token;
  } finally {
    await ctx.dispose();
  }
}
