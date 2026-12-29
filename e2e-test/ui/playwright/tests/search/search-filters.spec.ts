/**
 * Search Filters V2 tests.
 *
 * Uses base-test — authenticated context via loginFixture, no login step
 * needed. SearchPage constructed in beforeEach with logger.
 */

import { test, expect } from '../../fixtures/base-test';
import { SearchPage } from '../../pages/search.page';
import { GLOBAL_FEATURE_FLAGS } from '../../utils/test-feature-flags';
import { DomainTag, TestTag } from '../../utils/test-tags';

test.use({ featureName: 'search' });

test.describe('Search Filters V2', () => {
  let searchPage: SearchPage;

  test.beforeEach(async ({ page, logger, logDir, apiMock }) => {
    await apiMock.setFeatureFlags(GLOBAL_FEATURE_FLAGS);
    searchPage = new SearchPage(page, logger, logDir);
    await searchPage.navigateToHome();
  });

  test('should show search filters v2 by default', { tag: [DomainTag.Catalog] }, async () => {
    await searchPage.search('*');
    await searchPage.expectFiltersV2Visible();
    await searchPage.expectFiltersV1NotVisible();
  });

  test('should add and remove multiple filters with no issues', { tag: [TestTag.P0, DomainTag.Catalog] }, async () => {
    await searchPage.search('*');

    await searchPage.selectFilterOption('Type', 'Datasets');
    await searchPage.expectUrlContains('filter__entityType');
    await searchPage.expectActiveFilter('Datasets');

    await searchPage.selectFilterOption('Platform', 'HDFS');
    await searchPage.expectUrlContains('filter_platform');
    await searchPage.expectActiveFilter('HDFS');

    await searchPage.expectActiveFilter('Datasets');
    await searchPage.expectActiveFilter('HDFS');

    await searchPage.removeActiveFilter('Datasets');
    await searchPage.expectUrlNotContains('filter__entityType');
    await searchPage.expectActiveFilterNotVisible('Datasets');

    await searchPage.expectActiveFilter('HDFS');

    await searchPage.clearAllFilters();
    await searchPage.expectUrlNotContains('filter_platform');
    await searchPage.expectActiveFilterNotVisible('HDFS');
  });

  test('shows a readable label for a constant-style subtype', { tag: [DomainTag.Catalog] }, async () => {
    // The seeded user's subtype is stored as SERVICE_ACCOUNT.
    await searchPage.search('Playwright Search Service Account');
    await searchPage.selectFilterOption('Type', 'Service Accounts');
    await searchPage.expectActiveFilter('Service Account');
    await expect(searchPage.searchResults.getByText('Playwright Search Service Account')).toBeVisible();
  });

  test('should filter by type and verify results', { tag: [DomainTag.Catalog] }, async () => {
    await searchPage.search('*');
    await searchPage.selectFilterOption('Type', 'Datasets');
    await searchPage.expectUrlContains('filter__entityType');
    await searchPage.expectActiveFilter('Datasets');
    await searchPage.expectPaginationVisible();
  });

  test('should filter by platform and verify results', { tag: [DomainTag.Catalog] }, async () => {
    await searchPage.search('*');
    await searchPage.selectFilterOption('Platform', 'Hive');
    await searchPage.expectUrlContains('filter_platform');
    await searchPage.expectActiveFilter('Hive');
    await searchPage.expectPaginationVisible();
  });

  test('should handle multiple active filters correctly', { tag: [DomainTag.Catalog] }, async () => {
    await searchPage.search('*');

    await searchPage.selectFilterOption('Type', 'Datasets');
    await searchPage.expectActiveFilter('Datasets');

    await searchPage.selectFilterOption('Platform', 'Hive');
    await searchPage.expectActiveFilter('Hive');

    await searchPage.removeActiveFilter('Datasets');
    await searchPage.expectActiveFilterNotVisible('Datasets');
    await searchPage.expectActiveFilter('Hive');
  });
});
