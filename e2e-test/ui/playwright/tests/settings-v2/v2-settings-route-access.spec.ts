/**
 * Settings pages the sidebar hides stay closed when their URL is typed.
 *
 * The settings sidebar hides an admin page from a user without its privilege. Opening that page's URL
 * directly must not get around it: the user is sent to the page /settings itself lands on. An admin's
 * direct link still opens the page.
 *
 * Test data strategy: the suite provisions its own native Reader (invite token + /signUp, idempotent
 * across re-runs), like the homepage collection spec, and checks it in a separate browser context.
 * Nothing else is created.
 */
import type { APIRequestContext, Browser, Page } from '@playwright/test';
import { test, expect } from '../../fixtures/base-test';
import { users, type UserCredentials } from '../../data/users';
import { BaseSettingsPage } from '../../pages/settings/base.settings.page';
import { DATAHUB_GRAPHQL_PATH } from '../../utils/constants';
import { DomainTag } from '../../utils/test-tags';

const FRONTEND_URL = process.env.BASE_URL || 'http://localhost:9002';

const READER: UserCredentials = {
  username: 'settings-access-reader-e2e@example.com',
  password: 'E2eSettingsAccess!1',
  displayName: 'Settings Access Reader E2E',
};

const READER_ROLE_URN = 'urn:li:dataHubRole:Reader';

/**
 * Settings pages a Reader holds no privilege for. None of them checks access itself, so only the
 * settings route guard keeps them closed.
 */
const ADMIN_PAGES = ['identities', 'permissions', 'policies', 'ownership', 'posts', 'features'];

async function gql<T>(ctx: APIRequestContext, query: string, variables: Record<string, unknown>) {
  const resp = await ctx.post(DATAHUB_GRAPHQL_PATH, { data: { query, variables } });
  expect(resp.ok()).toBe(true);
  const body = await resp.json();
  expect(body.errors, `GraphQL errors: ${JSON.stringify(body.errors)}`).toBeUndefined();
  return body.data as T;
}

async function loginApi(ctx: APIRequestContext, username: string, password: string): Promise<boolean> {
  const resp = await ctx.post('/logIn', { data: { username, password } });
  return resp.ok();
}

/** Create the suite's Reader if it does not exist yet (re-runs are a no-op), then (re)assign the role. */
async function ensureReader(adminCtx: APIRequestContext, readerCtx: APIRequestContext): Promise<void> {
  if (!(await loginApi(readerCtx, READER.username, READER.password))) {
    const data = await gql<{ getInviteToken: { inviteToken: string } }>(
      adminCtx,
      `query getInviteToken($input: GetInviteTokenInput!) { getInviteToken(input: $input) { inviteToken } }`,
      { input: {} },
    );
    // Sign up from the Reader's context: signing up logs the new user in, which would replace the
    // admin session the role assignment below needs.
    const signUp = await readerCtx.post('/signUp', {
      data: {
        fullName: READER.displayName,
        email: READER.username,
        password: READER.password,
        title: 'Test User',
        inviteToken: data.getInviteToken.inviteToken,
      },
    });
    expect(signUp.ok()).toBe(true);
  }
  await gql(adminCtx, `mutation batchAssignRole($input: BatchAssignRoleInput!) { batchAssignRole(input: $input) }`, {
    input: { roleUrn: READER_ROLE_URN, actors: [`urn:li:corpuser:${READER.username}`] },
  });
}

/** A page in a fresh browser context logged in as the suite's Reader. */
async function readerPage(browser: Browser): Promise<Page> {
  const ctx = await browser.newContext({ baseURL: FRONTEND_URL });
  expect(await loginApi(ctx.request, READER.username, READER.password)).toBe(true);
  const page = await ctx.newPage();
  // A brand-new user gets the welcome modal and the onboarding tour, both of which overlay the page.
  await new BaseSettingsPage(page).skipOnboardingOnLoad();
  return page;
}

/** The first path segment under /settings of the page's current URL. */
function settingsSection(page: Page): string | undefined {
  return new URL(page.url()).pathname.split('/')[2];
}

test.describe('Settings pages hidden from the sidebar', () => {
  test.describe.configure({ timeout: 120_000 });

  test.beforeAll(async ({ playwright }) => {
    const adminCtx = await playwright.request.newContext({ baseURL: FRONTEND_URL });
    const readerCtx = await playwright.request.newContext({ baseURL: FRONTEND_URL });
    try {
      expect(await loginApi(adminCtx, users.admin.username, users.admin.password)).toBe(true);
      await ensureReader(adminCtx, readerCtx);
    } finally {
      await adminCtx.dispose();
      await readerCtx.dispose();
    }
  });

  test(
    'an admin page typed into the URL sends a Reader to the settings landing page',
    { tag: [DomainTag.Catalog] },
    async ({ browser }) => {
      const reader = await readerPage(browser);
      try {
        await reader.goto('/settings');
        await expect(reader).toHaveURL(/\/settings\/[^/]+/);
        const landing = settingsSection(reader);
        expect(ADMIN_PAGES).not.toContain(landing);

        for (const adminPage of ADMIN_PAGES) {
          await test.step(adminPage, async () => {
            await reader.goto(`/settings/${adminPage}`);
            await expect.poll(() => settingsSection(reader), { timeout: 30_000 }).toBe(landing);
          });
        }
      } finally {
        await reader.context().close();
      }
    },
  );
});

// Outside the describe above: an admin needs no Reader, so this test doesn't run its setup.
test('an admin page typed into the URL opens for an admin', { tag: [DomainTag.Catalog] }, async ({ page }) => {
  await page.goto('/settings/identities');
  await expect(page).toHaveURL(/\/settings\/identities/);
  await expect(page.getByTestId('manage-users-groups-v2')).toBeVisible();
});
