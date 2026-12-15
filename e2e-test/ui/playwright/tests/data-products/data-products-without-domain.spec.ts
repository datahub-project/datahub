/**
 * Data Products without a Domain, from the Data Products page (`/marketplace`).
 *
 * - An admin (Manage All Data Products) creates a Data Product with or without a Domain, and
 *   optionally under a parent Data Product; the form validates and resets.
 * - A Reader or a user with no role gets disabled create buttons and cannot open the form.
 * - An admin removes a Data Product's Domain from its sidebar; a Reader gets no remove icon.
 *
 * Permission cases run as real users from helpers/role-user-helper (no `getMe` patching), so they
 * cover the backend's role-to-privilege mapping too.
 *
 * Seeds (tests/data-products/fixtures/data.json): the Domain pw-data-product-domain and the parent
 * Data Product pw-dp-without-domain-parent, which has no Domain. Tests never change the seeds; every
 * Data Product they create is tracked for cleanup, so the parent's subtree doesn't grow.
 */
import type { Page } from '@playwright/test';
import { test, expect } from '../../fixtures/base-test';
import { roleUsers, type UserCredentials } from '../../data/users';
import { DataProductHelper } from '../../helpers/data-product-helper';
import {
  FRONTEND_URL,
  adminApiContext,
  ensureRoleUser,
  roleUserPage,
  type RoleName,
} from '../../helpers/role-user-helper';
import { DataProductPage } from '../../pages/data-product.page';
import { DataProductsHomePage } from '../../pages/data-products-home.page';
import { withRandomSuffix } from '../../utils/random';
import { DomainTag } from '../../utils/test-tags';

test.use({ featureName: 'data-products' });

const DOMAIN_URN = 'urn:li:domain:pw-data-product-domain';
const DOMAIN_NAME = 'PW Data Product Domain';
const PARENT_URN = 'urn:li:dataProduct:pw-dp-without-domain-parent';
const PARENT_NAME = 'PW Parent Data Product';

const CREATE_TOOLTIP = 'Create data product';
const CREATE_UNAUTHORIZED =
  'You do not have permission to create Data Products here. Try creating one from the Data Products tab of a Domain you manage.';

const READER = roleUsers.dataProductReader;

const NO_ROLE_USER = roleUsers.dataProductNoRole;

/** Provision the suite's role user once per describe. Its UI runs in pages from `roleUserPage`. */
function provisionRoleUser(credentials: UserCredentials, role: RoleName | null): void {
  test.beforeAll(async ({ playwright }) => {
    const adminCtx = await adminApiContext(playwright.request);
    const userCtx = await playwright.request.newContext({ baseURL: FRONTEND_URL });
    try {
      await ensureRoleUser(adminCtx, userCtx, { credentials, role });
    } finally {
      await adminCtx.dispose();
      await userCtx.dispose();
    }
  });
}

test.describe('Create from the Data Products page', () => {
  let homePage: DataProductsHomePage;
  let dataProductPage: DataProductPage;
  let dataProducts: DataProductHelper;

  test.beforeEach(async ({ page, logger, logDir }) => {
    homePage = new DataProductsHomePage(page, logger, logDir);
    dataProductPage = new DataProductPage(page, logger, logDir);
    dataProducts = new DataProductHelper(page);
    await homePage.goto();
  });

  test('creates a Data Product with no Domain', { tag: [DomainTag.Catalog] }, async ({ cleanup }) => {
    await homePage.expectTooltip(homePage.sidebarCreateButton, CREATE_TOOLTIP);
    await homePage.openCreateForm();
    await expect(homePage.modal).toContainText('Create Data Product');
    await homePage.expectNoDomainSelected();

    const name = withRandomSuffix('PWNoDomainProduct');
    await homePage.fillName(name);
    const { urn, input } = await homePage.submitCreate();
    cleanup.track(urn);
    expect(input.domainUrn ?? null).toBeNull();

    await homePage.expectCreatedToast();
    await dataProductPage.expectOnProfile(urn);
    await dataProductPage.expectProfileName(name);
    await dataProductPage.expectNoDomain();
    await homePage.expectTreeProduct(urn);
  });

  test('creates a Data Product with a Domain and a parent', { tag: [DomainTag.Catalog] }, async ({ cleanup }) => {
    await homePage.openCreateForm();
    const name = withRandomSuffix('PWDomainParentProduct');
    await homePage.fillName(name);
    await homePage.selectDomain(DOMAIN_URN, DOMAIN_NAME);
    await homePage.selectParent(PARENT_URN, PARENT_NAME);

    const { urn, input } = await homePage.submitCreate();
    cleanup.track(urn);
    expect(input.domainUrn).toBe(DOMAIN_URN);
    expect((input.properties as { parentDataProduct?: string }).parentDataProduct).toBe(PARENT_URN);

    await homePage.expectCreatedToast();
    await dataProductPage.expectOnProfile(urn);
    await dataProductPage.expectDomainChip(DOMAIN_NAME);
    await homePage.expectTreeChildUnderParent(PARENT_URN, urn);

    const created = await dataProducts.getDataProduct(urn);
    expect(created.domainUrn).toBe(DOMAIN_URN);
    expect(created.parentDataProductUrn).toBe(PARENT_URN);
  });

  test('creates a Data Product with a parent and no Domain', { tag: [DomainTag.Catalog] }, async ({ cleanup }) => {
    await homePage.openCreateForm();
    const name = withRandomSuffix('PWNoDomainChildProduct');
    await homePage.fillName(name);
    await homePage.selectParent(PARENT_URN, PARENT_NAME);

    const { urn, input } = await homePage.submitCreate();
    cleanup.track(urn);
    expect(input.domainUrn ?? null).toBeNull();
    expect((input.properties as { parentDataProduct?: string }).parentDataProduct).toBe(PARENT_URN);

    await homePage.expectCreatedToast();
    await dataProductPage.expectOnProfile(urn);
    await dataProductPage.expectNoDomain();
    // Passes before a reload because the new product is inserted into the tree locally.
    await homePage.expectTreeChildUnderParent(PARENT_URN, urn);

    const created = await dataProducts.getDataProduct(urn);
    expect(created.domainUrn).toBeNull();
    expect(created.parentDataProductUrn).toBe(PARENT_URN);

    // After a reload the tree has no local state left, so the child comes from the server.
    await homePage.expectTreeChildUnderParentAfterReload(PARENT_URN, urn);
  });

  test('Create needs a name', { tag: [DomainTag.Catalog] }, async () => {
    await homePage.openCreateForm();
    await expect(homePage.createSubmit).toBeDisabled();

    await homePage.fillName(withRandomSuffix('PWNameRequired'));
    await expect(homePage.createSubmit).toBeEnabled();

    await homePage.fillName('');
    await expect(homePage.createSubmit).toBeDisabled();
  });

  test('reopening the form resets it', { tag: [DomainTag.Catalog] }, async () => {
    await homePage.openCreateForm();
    await homePage.fillName(withRandomSuffix('PWReset'));
    await homePage.selectDomain(DOMAIN_URN, DOMAIN_NAME);
    await homePage.selectParent(PARENT_URN, PARENT_NAME);

    await homePage.cancelButton.click();
    await expect(homePage.modal).toBeHidden();
    await homePage.openCreateForm();

    await expect(homePage.nameInput).toHaveValue('');
    await homePage.expectNoDomainSelected();
    await homePage.expectNoParentSelected();
    await expect(homePage.createSubmit).toBeDisabled();
  });
});

test.describe('Domain on the Data Product sidebar', () => {
  test(
    "an admin removes a Data Product's Domain from its sidebar",
    { tag: [DomainTag.Catalog] },
    async ({ page, cleanup, logger, logDir }) => {
      const dataProductPage = new DataProductPage(page, logger, logDir);
      const dataProducts = new DataProductHelper(page);
      const name = withRandomSuffix('PWRemoveDomainProduct');
      const urn = await dataProducts.createDataProduct(name, DOMAIN_URN);
      cleanup.track(urn);

      await dataProductPage.openProfile(urn);
      await dataProductPage.expectProfileName(name);
      await dataProductPage.expectDomainChip(DOMAIN_NAME);
      await expect(dataProductPage.domainChipRemoveIcon(DOMAIN_NAME)).toBeVisible();

      await dataProductPage.removeDomainFromSidebar(DOMAIN_NAME);
      await dataProductPage.expectNoDomain();
      // Its icon turns from a pencil into a plus; no test id tells them apart.
      await expect(dataProductPage.setDomainButton).toBeVisible();

      await dataProductPage.reload();
      await dataProductPage.expectNoDomain();
      await expect.poll(async () => (await dataProducts.getDataProduct(urn)).domainUrn).toBeNull();
    },
  );
});

test.describe('Data Products page without privileges', () => {
  test.describe.configure({ timeout: 120_000 });

  provisionRoleUser(NO_ROLE_USER, null);

  test(
    'a user with no role sees disabled create buttons',
    { tag: [DomainTag.Catalog] },
    async ({ browser, logger, logDir }) => {
      const userPage = await roleUserPage(browser, NO_ROLE_USER);
      try {
        const homePage = new DataProductsHomePage(userPage, logger, logDir);
        await homePage.goto();

        await expect(homePage.sidebarCreateButton).toBeDisabled();
        await homePage.expectTooltip(homePage.sidebarCreateButton, CREATE_UNAUTHORIZED);
        await expect(homePage.headerCreateButton).toBeDisabled();
        await homePage.expectTooltip(homePage.headerCreateButton, CREATE_UNAUTHORIZED);
      } finally {
        await userPage.context().close();
      }
    },
  );
});

/** Open a Reader page for each test. Fixtures (cleanup, admin GraphQL) stay on the admin. */
function readerPagePerTest(): () => Page {
  let readerPage: Page;
  test.beforeEach(async ({ browser }) => {
    readerPage = await roleUserPage(browser, READER);
  });
  test.afterEach(async () => {
    await readerPage?.context().close();
  });
  return () => readerPage;
}

test.describe('Reader on Data Products', () => {
  test.describe.configure({ timeout: 120_000 });

  provisionRoleUser(READER, 'Reader');
  const readerPage = readerPagePerTest();

  test('a Reader sees disabled create buttons', { tag: [DomainTag.Catalog] }, async ({ logger, logDir }) => {
    const homePage = new DataProductsHomePage(readerPage(), logger, logDir);
    await homePage.goto();

    await expect(homePage.sidebarCreateButton).toBeDisabled();
    await homePage.expectTooltip(homePage.sidebarCreateButton, CREATE_UNAUTHORIZED);
    await expect(homePage.headerCreateButton).toBeDisabled();
    await homePage.expectTooltip(homePage.headerCreateButton, CREATE_UNAUTHORIZED);
  });

  test(
    'a Reader sees the Domain chip without a remove icon',
    { tag: [DomainTag.Catalog] },
    async ({ page, cleanup, logger, logDir }) => {
      const name = withRandomSuffix('PWReaderDomainChip');
      const urn = await new DataProductHelper(page).createDataProduct(name, DOMAIN_URN);
      cleanup.track(urn);

      const dataProductPage = new DataProductPage(readerPage(), logger, logDir);
      await dataProductPage.openProfile(urn);
      await dataProductPage.expectReadOnlyProfileName(name);
      await dataProductPage.expectDomainChip(DOMAIN_NAME);
      // set-domain-button is not checked: it is disabled for a Reader.
      await dataProductPage.expectDomainChipNotRemovable(DOMAIN_NAME);
    },
  );
});
