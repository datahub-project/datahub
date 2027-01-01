/**
 * Search Filters — operator menu on a free-text filter.
 *
 * A free-form text structured property that is shown in search filters takes a typed value and
 * defaults to "contains". Choosing "equals" from the operator menu of the active filter must
 * show "equals" there, and keep showing it after a reload.
 */

import { test } from '../../fixtures/base-test';
import { SearchPage } from '../../pages/search.page';
import { GLOBAL_FEATURE_FLAGS } from '../../utils/test-feature-flags';
import { DomainTag } from '../../utils/test-tags';

test.use({ featureName: 'search' });

const DATASET_NAME = 'fct_playwright_free_text_property';
const PROPERTY_NAME = 'Playwright Release Note';
const PROPERTY_FIELD = 'structuredProperties.playwright.searchFreeTextNote';
const PROPERTY_VALUE = 'nightly';

test.describe('Search Filters — free-text operator', () => {
  let searchPage: SearchPage;

  test.beforeEach(async ({ page, logger, logDir, apiMock }) => {
    await apiMock.setFeatureFlags(GLOBAL_FEATURE_FLAGS);
    searchPage = new SearchPage(page, logger, logDir);
    await searchPage.navigateToHome();
  });

  test(
    'choosing equals on a free-text filter shows equals, not contains',
    { tag: [DomainTag.Catalog] },
    async ({ page }) => {
      await searchPage.search(DATASET_NAME);
      await searchPage.expectFiltersV2Visible();

      await searchPage.applyTextFilter(PROPERTY_NAME, PROPERTY_VALUE);
      await searchPage.expectActiveFilterOperator(PROPERTY_FIELD, 'contains');
      await searchPage.expectTextVisible(DATASET_NAME);

      await searchPage.selectActiveFilterOperator(PROPERTY_FIELD, 'equals');
      await searchPage.expectUrlContains('___false___EQUAL___');
      await searchPage.expectActiveFilterOperator(PROPERTY_FIELD, 'equals');
      await searchPage.expectTextVisible(DATASET_NAME);

      await page.reload();
      await searchPage.dismissOnboardingOverlays();
      await searchPage.expectActiveFilterOperator(PROPERTY_FIELD, 'equals');
    },
  );
});
