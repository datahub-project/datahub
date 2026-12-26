/**
 * Search — column results name their dataset.
 *
 * A column (schema field) result shows only its field path, so equally named columns of different
 * datasets look the same. With the showSchemaFieldParentInSearch flag on, the result gets a second
 * line, "of <dataset> (<dataset full name>.<field path>)", that opens the dataset's Columns tab
 * with that column selected. With the flag off the result shows no such line.
 *
 * Seeds one dataset and one of its columns as a searchable schema field in
 * tests/search/fixtures/data.json.
 */

import { test, expect } from '../../fixtures/base-test';
import { DatasetPage } from '../../pages/dataset.page';
import { SearchPage } from '../../pages/search.page';
import { TIMEOUTS } from '../../utils/constants';
import { GLOBAL_FEATURE_FLAGS } from '../../utils/test-feature-flags';
import { DomainTag } from '../../utils/test-tags';

test.use({ featureName: 'search' });

const DATASET_FULL_NAME = 'playwright_db.shipping.fct_playwright_parcels';
const DATASET_URN = `urn:li:dataset:(urn:li:dataPlatform:hive,${DATASET_FULL_NAME},PROD)`;
const DATASET_TITLE = 'fct_playwright_parcels';
const COLUMN = 'playwright_parcel_weight_kg';
const COLUMN_DESCRIPTION = 'Weight of the parcel in kilograms';
const FULL_FIELD_SPEC = `${DATASET_FULL_NAME}.${COLUMN}`;

test.describe('Search — column results', { tag: [DomainTag.Catalog] }, () => {
  test('name their dataset and open the column when the flag is on', async ({ page, logger, logDir, apiMock }) => {
    await apiMock.setFeatureFlags({ ...GLOBAL_FEATURE_FLAGS, showSchemaFieldParentInSearch: true });
    const searchPage = new SearchPage(page, logger, logDir);
    const datasetPage = new DatasetPage(page, logger, logDir);
    await searchPage.navigateToHome();

    await searchPage.search(COLUMN);
    await expect(searchPage.columnResultParentLine()).toHaveText(`of ${DATASET_TITLE} (${FULL_FIELD_SPEC})`, {
      timeout: TIMEOUTS.LONG,
    });

    await searchPage.openColumnFromResult(FULL_FIELD_SPEC);
    await expect(page).toHaveURL(
      (url) =>
        decodeURIComponent(url.pathname) === `/dataset/${DATASET_URN}/Columns` &&
        url.searchParams.get('highlightedPath') === COLUMN,
    );
    // The Columns tab has rendered the column, so a missing drawer below is about the selection, not loading.
    await expect(page.getByTestId(`schema-field-${COLUMN}`)).toBeVisible({ timeout: TIMEOUTS.EXTRA_LONG });
    await expect(datasetPage.fieldDrawer.getByText(COLUMN_DESCRIPTION)).toBeVisible({ timeout: TIMEOUTS.LONG });
  });

  test('show no dataset line when the flag is off', async ({ page, logger, logDir, apiMock }) => {
    await apiMock.setFeatureFlags({ ...GLOBAL_FEATURE_FLAGS, showSchemaFieldParentInSearch: false });
    const searchPage = new SearchPage(page, logger, logDir);
    await searchPage.navigateToHome();

    await searchPage.search(COLUMN);
    // The column result itself is there (dataset results carry the dataset's name as their title).
    await expect(page.getByTestId('entity-title').filter({ hasText: COLUMN })).toBeVisible({
      timeout: TIMEOUTS.LONG,
    });
    await expect(searchPage.columnResultParentLine()).toHaveCount(0);
  });
});
