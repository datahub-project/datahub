/**
 * Global search discovery for Semantic Models and Metrics.
 *
 * Prerequisites: fixtures/data.json (featureName: 'metrics')
 */

import { test, expect } from '../../fixtures/base-test';
import { SearchPage } from '../../pages/search.page';
import { MetricsPage } from '../../pages/metrics.page';
import { AutocompletePage } from '../../pages/autocomplete.page';
import { TIMEOUTS } from '../../utils/constants';
import { METRICS_FEATURE_FLAGS, NAMES, SEMANTIC_MODEL_ORDERS_URN, TOTAL_REVENUE_URN } from './constants';
import { DomainTag } from '../../utils/test-tags';

test.use({ featureName: 'metrics' });

test.describe('Metrics global search', () => {
  let searchPage: SearchPage;
  let metricsPage: MetricsPage;
  let autocompletePage: AutocompletePage;

  test.beforeEach(async ({ page, logger, logDir, apiMock }) => {
    await apiMock.setFeatureFlags(METRICS_FEATURE_FLAGS);
    searchPage = new SearchPage(page, logger, logDir);
    metricsPage = new MetricsPage(page, logger, logDir);
    autocompletePage = new AutocompletePage(page, logger, logDir);
    await searchPage.navigateToHome();
  });

  test(
    'finds semantic model by name and opens Metrics-wrapped detail',
    { tag: [DomainTag.Catalog] },
    async ({ page }) => {
      await searchPage.search(NAMES.ORDERS_MODEL);
      await searchPage.expectHasResults();
      await searchPage.openResultByUrn(SEMANTIC_MODEL_ORDERS_URN);

      await expect(page).toHaveURL(/\/semanticModel\//, { timeout: TIMEOUTS.LONG });
      await metricsPage.expectEntityNamed(NAMES.ORDERS_MODEL);
      await expect(metricsPage.sidebar).toBeVisible({ timeout: TIMEOUTS.LONG });
    },
  );

  test('finds metric by name and opens Metrics-wrapped detail', { tag: [DomainTag.Catalog] }, async ({ page }) => {
    await searchPage.search(NAMES.TOTAL_REVENUE);
    await searchPage.expectHasResults();
    await searchPage.openResultByUrn(TOTAL_REVENUE_URN);

    await expect(page).toHaveURL(/\/metric\//, { timeout: TIMEOUTS.LONG });
    await metricsPage.expectEntityNamed(NAMES.TOTAL_REVENUE);
    await expect(metricsPage.sidebar).toBeVisible({ timeout: TIMEOUTS.LONG });
  });

  test(
    'filters search results by Semantic Models and Metrics types',
    { tag: [DomainTag.Catalog] },
    async ({ page }) => {
      await searchPage.search('Orders');
      await searchPage.expectHasResults();

      const hasTypeFilter = await searchPage.isFilterAvailable('Type');
      test.skip(!hasTypeFilter, 'Type filter not available in this environment');

      const typeDropdown = page.getByTestId('filter-dropdown-Type');
      await typeDropdown.click();
      // Option checkboxes have no accessible name; clicking the option row toggles it.
      // Anchored so it cannot match the "Semantic Model Dataset" subtype nested under Dataset, which
      // renders above this row once the dropdown's aggregation query returns.
      const semanticOption = searchPage.filterDropdownMenu.getByText(/^Semantic Models?$/i).first();
      const metricOption = searchPage.filterDropdownMenu.getByText(/^Metrics?$/i).first();

      if (await semanticOption.isVisible().catch(() => false)) {
        await semanticOption.click();
        await searchPage.applyFilterSelection(typeDropdown);
        await expect(page.getByText(NAMES.ORDERS_MODEL, { exact: false }).first()).toBeVisible({
          timeout: TIMEOUTS.LONG,
        });
      } else if (await metricOption.isVisible().catch(() => false)) {
        await metricOption.click();
        await searchPage.applyFilterSelection(typeDropdown);
        await expect(page.getByText(NAMES.TOTAL_REVENUE, { exact: false }).first()).toBeVisible({
          timeout: TIMEOUTS.LONG,
        });
      } else {
        throw new Error('Type filter opened but neither Semantic Model nor Metric option was visible');
      }
    },
  );

  test(
    'restores search state after opening a result and navigating back',
    { tag: [DomainTag.Catalog] },
    async ({ page }) => {
      await searchPage.search(NAMES.TOTAL_REVENUE);
      await searchPage.expectHasResults();
      const searchUrl = page.url();

      await searchPage.openResultByUrn(TOTAL_REVENUE_URN);
      await expect(page).toHaveURL(/\/metric\//, { timeout: TIMEOUTS.LONG });

      await page.goBack();
      await expect(page).toHaveURL(searchUrl, { timeout: TIMEOUTS.LONG });
      await expect(page.getByText(NAMES.TOTAL_REVENUE, { exact: false }).first()).toBeVisible({
        timeout: TIMEOUTS.LONG,
      });
    },
  );

  test('shows autocomplete suggestions for metrics entities', { tag: [DomainTag.Catalog] }, async ({ page }) => {
    // V3 autocomplete is a phrase prefix of the name, so this query matches the semantic
    // model named "PW Orders Model" and not the related logical dataset.
    await autocompletePage.typeInSearchBar(NAMES.ORDERS_MODEL);
    await autocompletePage.expectAutocompleteVisible();
    await expect(page.getByTestId(`autocomplete-item-${SEMANTIC_MODEL_ORDERS_URN}`)).toBeVisible({
      timeout: TIMEOUTS.LONG,
    });
  });
});
