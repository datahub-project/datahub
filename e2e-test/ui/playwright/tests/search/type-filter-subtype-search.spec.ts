/**
 * Searching inside the Type filter finds subtypes by name, even when the name of their entity type
 * does not match the search.
 */

import { expect } from '@playwright/test';

import { test } from '../../fixtures/base-test';
import { SearchPage } from '../../pages/search.page';
import { GLOBAL_FEATURE_FLAGS } from '../../utils/test-feature-flags';
import { DomainTag } from '../../utils/test-tags';

// The catalog-matrix feature seeds a container with the Database subtype.
test.use({ featureName: 'catalog-matrix' });

test.describe('Type filter search', () => {
  let searchPage: SearchPage;

  test.beforeEach(async ({ page, logger, logDir, apiMock }) => {
    await apiMock.setFeatureFlags(GLOBAL_FEATURE_FLAGS);
    searchPage = new SearchPage(page, logger, logDir);
    await searchPage.navigateToHome();
  });

  test('finds a subtype by name when its entity type does not match', { tag: [DomainTag.Catalog] }, async () => {
    await searchPage.search('*');
    await searchPage.searchWithinFilter('Type', 'database');

    const menu = searchPage.filterDropdownMenu;
    await expect(menu.getByTestId('filter-option-Containers')).toBeVisible();
    await expect(menu.getByTestId(/^filter-option-Databases?$/i)).toBeVisible();
    await expect(menu.getByTestId('filter-option-Datasets')).toHaveCount(0);
  });
});
