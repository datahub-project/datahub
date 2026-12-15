/**
 * Suite-owned native users with a given role.
 *
 * Specs that exercise permissions provision their own user instead of patching `getMe`: an invite
 * token from the admin plus `/signUp` creates it on the first run, later runs just log in, and the
 * role is (re)assigned on every run so a role left behind by an earlier run never leaks. Each
 * suite uses a username of its own, so suites don't share role state.
 *
 * The admin `APIRequestContext` must already be logged in (see `adminApiContext`). Fixtures
 * (seeding, the GMS token, cleanup) stay on the default admin user; only the UI or GraphQL steps
 * under test run as the role user.
 */
import type { APIRequest, APIRequestContext, Browser, Page } from '@playwright/test';
import { users, type UserCredentials } from '../data/users';
import { LoginPage } from '../pages/login.page';
import { DATAHUB_GRAPHQL_PATH, REDUCED_MOTION } from '../utils/constants';

export const FRONTEND_URL = process.env.BASE_URL || 'http://localhost:9002';

/** Built-in DataHub roles; `null` means no role at all. */
export type RoleName = 'Reader' | 'Editor' | 'Admin';

export type RoleUserOptions = {
  credentials: UserCredentials;
  role: RoleName | null;
};

const GET_INVITE_TOKEN = `
  query getInviteToken($input: GetInviteTokenInput!) {
    getInviteToken(input: $input) { inviteToken }
  }
`;

const BATCH_ASSIGN_ROLE = `
  mutation batchAssignRole($input: BatchAssignRoleInput!) {
    batchAssignRole(input: $input)
  }
`;

/** Log a request context in through the frontend's `/logIn`; false when the credentials are rejected. */
export async function loginApi(ctx: APIRequestContext, credentials: UserCredentials): Promise<boolean> {
  const resp = await ctx.post('/logIn', { data: { username: credentials.username, password: credentials.password } });
  return resp.ok();
}

/** A frontend request context logged in as the default admin. The caller disposes it. */
export async function adminApiContext(request: APIRequest): Promise<APIRequestContext> {
  const ctx = await request.newContext({ baseURL: FRONTEND_URL });
  if (!(await loginApi(ctx, users.admin))) {
    await ctx.dispose();
    throw new Error(`Admin login failed for ${users.admin.username}`);
  }
  return ctx;
}

/** Run a GraphQL operation through a frontend request context, as whoever it is logged in as. */
export async function roleUserGql<T>(
  userCtx: APIRequestContext,
  query: string,
  variables: Record<string, unknown> = {},
): Promise<T> {
  const resp = await userCtx.post(DATAHUB_GRAPHQL_PATH, { data: { query, variables } });
  if (!resp.ok()) {
    throw new Error(`GraphQL request failed: ${resp.status()} ${await resp.text()}`);
  }
  const body = (await resp.json()) as { data?: T; errors?: unknown[] };
  if (body.errors?.length) {
    throw new Error(`GraphQL errors: ${JSON.stringify(body.errors)}`);
  }
  return body.data as T;
}

/**
 * Make sure the user exists, is logged in on `userCtx`, and has exactly `role` (no role for
 * `null`). Idempotent across re-runs.
 */
export async function ensureRoleUser(
  adminCtx: APIRequestContext,
  userCtx: APIRequestContext,
  { credentials, role }: RoleUserOptions,
): Promise<void> {
  if (!(await loginApi(userCtx, credentials))) {
    const data = await roleUserGql<{ getInviteToken: { inviteToken: string } }>(adminCtx, GET_INVITE_TOKEN, {
      input: {},
    });
    const signUp = await userCtx.post('/signUp', {
      data: {
        fullName: credentials.displayName ?? credentials.username,
        email: credentials.username,
        password: credentials.password,
        title: 'Test User',
        inviteToken: data.getInviteToken.inviteToken,
      },
    });
    // Another worker may have signed the same user up in the meantime; logging in settles it either way.
    if (!(await loginApi(userCtx, credentials))) {
      throw new Error(
        `Could not sign up or log in ${credentials.username}: /signUp returned ${signUp.status()} ${await signUp.text()}`,
      );
    }
  }
  // Without roleUrn, batchAssignRole removes the actor's role.
  await roleUserGql(adminCtx, BATCH_ASSIGN_ROLE, {
    input: {
      ...(role ? { roleUrn: `urn:li:dataHubRole:${role}` } : {}),
      actors: [`urn:li:corpuser:${credentials.username}`],
    },
  });
}

/** A page in a fresh browser context, logged in through the UI as the given user. Close its context when done. */
export async function roleUserPage(browser: Browser, credentials: UserCredentials): Promise<Page> {
  const ctx = await browser.newContext({ baseURL: FRONTEND_URL, reducedMotion: REDUCED_MOTION });
  // A brand-new user gets the welcome modal and the onboarding tour, both of which overlay the page.
  await ctx.addInitScript(() => {
    localStorage.setItem('skipWelcomeModal', 'true');
    localStorage.setItem('skipOnboardingTour', 'true');
  });
  const page = await ctx.newPage();
  const loginPage = new LoginPage(page);
  await loginPage.navigateToLogin();
  await loginPage.login(credentials.username, credentials.password);
  return page;
}
