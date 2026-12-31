/**
 * Access Tab Tests
 *
 * Covers the Access tab, which lists the external roles assigned to an entity:
 * - The tab loads the assigned role on every entity type that supports roles
 * - Requesting a role opens the role's request URL
 * - The tab is hidden when the showAccessManagement flag is off
 *
 * Seeds (tests/access-management/fixtures/data.json): the role pw_access_role, and one dataset,
 * dashboard, container and data product with that role assigned.
 */

import { test, expect } from '../../fixtures/base-test';
import { AccessManagementPage } from '../../pages/access-management.page';
import { DomainTag } from '../../utils/test-tags';

test.use({ featureName: 'access-management' });

const ROLE_NAME = 'PW Access Role';
const ROLE_DESCRIPTION = 'Read access requested through Playwright';
const REQUEST_URL = 'https://access.example.com/request/pw_access_role';

const DATA_PRODUCT = { label: 'data product', path: 'dataProduct', urn: 'urn:li:dataProduct:pw_access_data_product' };

const ENTITIES = [
  { label: 'dataset', path: 'dataset', urn: 'urn:li:dataset:(urn:li:dataPlatform:hive,pw_access_dataset,PROD)' },
  { label: 'dashboard', path: 'dashboard', urn: 'urn:li:dashboard:(looker,pw_access_dashboard)' },
  { label: 'container', path: 'container', urn: 'urn:li:container:pw_access_container' },
  DATA_PRODUCT,
];

test.describe('Access tab', () => {
  let accessPage: AccessManagementPage;

  test.beforeEach(async ({ page, logger, logDir }) => {
    accessPage = new AccessManagementPage(page, logger, logDir);
  });

  for (const entity of ENTITIES) {
    test(`lists the role assigned to a ${entity.label}`, { tag: [DomainTag.Catalog] }, async ({ apiMock }) => {
      await apiMock.setFeatureFlags({ showAccessManagement: true });

      await accessPage.openProfile(entity.path, entity.urn);
      await accessPage.openAccessTab();

      await accessPage.expectRequestableRole(ROLE_NAME, ROLE_DESCRIPTION);
    });
  }

  test("requesting a role opens the role's request URL", { tag: [DomainTag.Catalog] }, async ({ apiMock, context }) => {
    await apiMock.setFeatureFlags({ showAccessManagement: true });
    await context.route(REQUEST_URL, (route) => route.fulfill({ contentType: 'text/html', body: 'Request form' }));

    await accessPage.openProfile(DATA_PRODUCT.path, DATA_PRODUCT.urn);
    await accessPage.openAccessTab();
    const requestPage = await accessPage.requestAccess(ROLE_NAME);

    await expect(requestPage).toHaveURL(REQUEST_URL);
  });

  test('is hidden when access management is disabled', { tag: [DomainTag.Catalog] }, async ({ apiMock }) => {
    await apiMock.setFeatureFlags({ showAccessManagement: false });

    await accessPage.openProfile(DATA_PRODUCT.path, DATA_PRODUCT.urn);

    await expect(accessPage.accessTab).toBeHidden();
  });
});
