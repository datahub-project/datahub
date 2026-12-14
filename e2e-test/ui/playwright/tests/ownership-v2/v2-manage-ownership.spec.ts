/**
 * Ownership Types Management V2 tests — migrated from Cypress e2e/ownershipV2/v2_manage_ownership.js
 *
 * Tests the complete CRUD workflow for custom ownership types in the settings page:
 * - Create a new ownership type
 * - Edit its description
 * - Delete it
 *
 * Uses base-test fixture for authenticated context.
 *
 * Prerequisites: None (test creates and deletes its own data)
 */

import { test } from '../../fixtures/base-test';
import { OwnershipManagementPage } from '../../pages/ownership-management.page';
import { TIMEOUTS } from '../../utils/constants';
import { withTimestamp } from '../../utils/random';
import { DomainTag, TestTag } from '../../utils/test-tags';

test.use({ featureName: 'ownership-v2' });

test.describe('manage ownership', () => {
  let ownershipPage: OwnershipManagementPage;

  test.beforeEach(async ({ page, logger, logDir, apiMock }) => {
    await apiMock.setFeatureFlags({ showNavBarRedesign: true });
    ownershipPage = new OwnershipManagementPage(page, logger, logDir);
    await ownershipPage.navigate();
  });

  test('create, edit, and delete ownership type', { tag: [TestTag.P0, DomainTag.Catalog] }, async ({ logger }) => {
    // Create and delete each wait for the search index, so allow for several reload cycles.
    test.setTimeout(TIMEOUTS.TEST_LONG);
    const testOwnershipType = withTimestamp('OT');
    const initialDescription = 'Test description';
    const editedDescription = 'Edited description';

    // CREATE: Add a new ownership type
    await ownershipPage.createOwnershipType(testOwnershipType, initialDescription);
    logger.info(`Created: ${testOwnershipType}`);

    // EDIT: Update the description
    await ownershipPage.editOwnershipType(testOwnershipType, editedDescription);
    await ownershipPage.expectItemVisible(editedDescription);
    logger.info(`Edited: ${testOwnershipType}`);

    // DELETE: Remove the ownership type
    await ownershipPage.deleteOwnershipType(testOwnershipType);
    logger.info(`Deleted: ${testOwnershipType}`);

    logger.info('Test completed successfully');
  });
});
