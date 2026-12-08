import { SnowflakeFormDetails } from '@pages/ingestion/base/sources/SnowflakeSource';
import { test, expect } from '../../fixtures/base-test';
import { IngestionV3Page } from '../../pages/ingestion/v3/ingestion-v3.page';
import { generateRandomString, withRandomSuffix } from '../../utils/random';
import { INGESTION_CLI_VERSION } from '../../utils/constants';
import { DomainTag, Requires, TestTag } from '../../utils/test-tags';

// Pre-seeded source names from tests/ingestion-v3/fixtures/data.json
const EXECUTE_SOURCE = 'playwright v3 execute source';
const EXECUTE_SOURCE_URN = 'urn:li:dataHubIngestionSource:playwright-v3-execute-source';
const RUN_DETAILS_SOURCE = 'playwright v3 run details source';
const SEARCH_SOURCE_1 = 'playwright v3 sources search apple';
const SEARCH_SOURCE_2 = 'playwright v3 sources search banana';
const FILTER_SOURCE = 'playwright v3 filter source';
const FILTER_CLI_SOURCE = 'playwright v3 filter cli source';
const FILTER_SEARCH = 'playwright v3 filter';
const LAST_RUN_SEARCH = 'playwright v3 last run';
const LAST_RUN_OLDER_SOURCE = 'playwright v3 last run older';
const LAST_RUN_NEWER_SOURCE = 'playwright v3 last run newer';
const LAST_RUN_SOURCE_URNS = [
  'urn:li:dataHubIngestionSource:playwright-v3-last-run-older',
  'urn:li:dataHubIngestionSource:playwright-v3-last-run-newer',
];
const PENDING_RUN_SOURCE = 'playwright v3 pending run';
const PENDING_RUN_SOURCE_URN = 'urn:li:dataHubIngestionSource:playwright-v3-pending-run';

test.use({ featureName: 'ingestion-v3' });

test.describe('ingestion sources', () => {
  let ingestionPage: IngestionV3Page;

  test.beforeEach(async ({ page, apiMock, logger, logDir }) => {
    ingestionPage = new IngestionV3Page(page, logger, logDir);

    await apiMock.setFeatureFlags({
      showNavBarRedesign: true,
    });

    await apiMock.suppressOnboardingModals();

    await ingestionPage.goto();
  });

  test('create, edit, and delete an ingestion source', { tag: [TestTag.P0, DomainTag.Ingestion] }, async () => {
    const suffix = generateRandomString();
    const sourceName = `ingestion source ${suffix}`;
    const sourceDetails: SnowflakeFormDetails = {
      accountId: `account${suffix}`,
      warehouseId: `warehouse${suffix}`,
      username: `user${suffix}`,
      password: `password${suffix}`,
      role: `role${suffix}`,
      authenticationType: 'userNameAndPassword',
    };
    const updatedSourceName = `updated ingestion source ${suffix}`;
    const updatedSourceDetails: SnowflakeFormDetails = { ...sourceDetails, password: `updated${suffix}` };

    const sourceUrn = await ingestionPage.sourcesTab.createIngestionSource(sourceName, {
      sourceType: 'Snowflake',
      fillForm: async () => {
        await ingestionPage.sourcesTab.snowflakeSource.fillForm(sourceDetails);
        await ingestionPage.sourcesTab.snowflakeSource.expectYamlRecipe(
          [
            sourceDetails.accountId,
            sourceDetails.warehouseId,
            sourceDetails.username,
            sourceDetails.password,
            sourceDetails.role,
          ].filter((value): value is string => !!value),
        );
      },
      schedule: { enabled: true, hour: '01' },
    });
    await ingestionPage.sourcesTab.expectSourceVisible(sourceName);
    await ingestionPage.sourcesTab.expectSourceStatusPending(sourceName);
    await ingestionPage.sourcesTab.expectSchedule(sourceName, '01:00 am');

    await ingestionPage.sourcesTab.updateIngestionSource(sourceUrn, {
      sourceName: updatedSourceName,
      displayName: sourceName,
      verifyForm: async () => {
        await ingestionPage.sourcesTab.snowflakeSource.expectFormValues(sourceDetails);
      },
      fillForm: async () => {
        await ingestionPage.sourcesTab.snowflakeSource.fillForm(updatedSourceDetails);
      },
      schedule: { enabled: true, hour: '06' },
    });
    await ingestionPage.sourcesTab.expectSourceVisible(updatedSourceName);
    await ingestionPage.sourcesTab.expectSchedule(updatedSourceName, '06:00 am');

    await ingestionPage.sourcesTab.deleteIngestionSource(sourceUrn, updatedSourceName);
    await ingestionPage.sourcesTab.expectSourceNotVisible(updatedSourceName);
  });

  test(
    'create and run an ingestion source',
    { tag: [TestTag.P0, DomainTag.Ingestion, Requires.DockerFreeInvestigation] },
    async ({ cleanup }) => {
      test.slow();

      const sourceName = withRandomSuffix('create and run source');

      const sourceUrn = await ingestionPage.sourcesTab.createIngestionSource(sourceName, {
        sourceType: 'Custom',
        fillForm: async () => {
          await ingestionPage.sourcesTab.customSource.fillForm();
        },
        shouldRun: true,
        cliVersion: INGESTION_CLI_VERSION,
      });
      cleanup.track(sourceUrn);
    },
  );

  test(
    'execute an ingestion source',
    { tag: [TestTag.P0, DomainTag.Ingestion, Requires.DockerFreeInvestigation] },
    async () => {
      test.slow();

      await ingestionPage.sourcesTab.runIngestionSource(EXECUTE_SOURCE_URN, EXECUTE_SOURCE);
      await ingestionPage.sourcesTab.expectSourceStatusContains(EXECUTE_SOURCE, 'Success');
    },
  );

  test('search for an ingestion source', { tag: [DomainTag.Ingestion] }, async () => {
    // Quotes select the exact template, so the shared tokens do not keep the other source.
    const quotedName = `"${SEARCH_SOURCE_1}"`;
    await ingestionPage.sourcesTab.typeSearchQuery(quotedName);

    await ingestionPage.sourcesTab.expectSourceVisible(SEARCH_SOURCE_1);
    await ingestionPage.sourcesTab.expectSourceNotVisible(SEARCH_SOURCE_2);

    await ingestionPage.sourcesTab.clearSearch();
  });

  test('filter ingestion sources by UI', { tag: [DomainTag.Ingestion] }, async () => {
    await ingestionPage.sourcesTab.typeSearchQuery(FILTER_SEARCH);
    await ingestionPage.sourcesTab.expectSourceVisible(FILTER_SOURCE);
    await ingestionPage.sourcesTab.expectSourceVisible(FILTER_CLI_SOURCE);
    await ingestionPage.sourcesTab.expectCliPillVisible();

    await ingestionPage.sourcesTab.selectTypeFilter('UI');

    await ingestionPage.sourcesTab.expectSourceNotVisible(FILTER_CLI_SOURCE);
    await ingestionPage.sourcesTab.expectCliPillNotVisible();
    await ingestionPage.sourcesTab.expectSourceVisible(FILTER_SOURCE);
  });

  test('view run details page', { tag: [DomainTag.Ingestion] }, async ({ page }) => {
    // Source and its SUCCESS execution are pre-seeded via fixtures/data.json.
    await ingestionPage.sourcesTab.search(RUN_DETAILS_SOURCE);
    await ingestionPage.sourcesTab.expectSourceVisible(RUN_DETAILS_SOURCE);

    // Click the status badge in the Last Run column to navigate to run details
    await ingestionPage.sourcesTab.clickRunDetails(RUN_DETAILS_SOURCE);

    await ingestionPage.sourcesTab.expectRunDetailsPageVisible();
    await ingestionPage.sourcesTab.expectRunSuccessVisible();

    await ingestionPage.sourcesTab.navigateBackToIngestion();

    await expect(page).toHaveURL((url) => url.searchParams.get('query') === RUN_DETAILS_SOURCE);
    await ingestionPage.sourcesTab.expectSourceVisible(RUN_DETAILS_SOURCE);
  });

  test('keep the list search after cancelling create source', { tag: [DomainTag.Ingestion] }, async ({ page }) => {
    await ingestionPage.sourcesTab.search(SEARCH_SOURCE_1);

    await ingestionPage.sourcesTab.openCreateSourceModal();
    await ingestionPage.sourcesTab.cancelCreateSourceModal();

    await expect(page).toHaveURL((url) => url.searchParams.get('query') === SEARCH_SOURCE_1);
    await ingestionPage.sourcesTab.expectSourceVisible(SEARCH_SOURCE_1);
  });

  test('sort ingestion sources by last run', { tag: [DomainTag.Ingestion] }, async () => {
    await ingestionPage.sourcesTab.waitForLastRunsIndexed(LAST_RUN_SOURCE_URNS);
    await ingestionPage.goto();
    await ingestionPage.sourcesTab.typeSearchQuery(LAST_RUN_SEARCH);
    // The search refetch replaces the header with a spinner; sort once the filtered rows are back.
    await ingestionPage.sourcesTab.expectSourceVisible(LAST_RUN_OLDER_SOURCE);

    await ingestionPage.sourcesTab.sortByLastRun();
    await ingestionPage.sourcesTab.expectSourceOrder([LAST_RUN_OLDER_SOURCE, LAST_RUN_NEWER_SOURCE]);

    await ingestionPage.sourcesTab.sortByLastRun();
    await ingestionPage.sourcesTab.expectSourceOrder([LAST_RUN_NEWER_SOURCE, LAST_RUN_OLDER_SOURCE]);
  });

  test('filter ingestion sources by last run status', { tag: [DomainTag.Ingestion] }, async () => {
    await ingestionPage.sourcesTab.waitForLastRunsIndexed(LAST_RUN_SOURCE_URNS);
    await ingestionPage.goto();
    await ingestionPage.sourcesTab.typeSearchQuery(LAST_RUN_SEARCH);
    await ingestionPage.sourcesTab.expectSourceVisible(LAST_RUN_OLDER_SOURCE);

    await ingestionPage.sourcesTab.selectResultStatusFilter('FAILURE');

    await ingestionPage.sourcesTab.expectSourceVisible(LAST_RUN_NEWER_SOURCE);
    await ingestionPage.sourcesTab.expectSourceNotVisible(LAST_RUN_OLDER_SOURCE);
  });

  test('show when a pending run was requested', { tag: [DomainTag.Ingestion] }, async () => {
    await ingestionPage.sourcesTab.waitForLastRunsIndexed([PENDING_RUN_SOURCE_URN]);
    await ingestionPage.goto();
    await ingestionPage.sourcesTab.typeSearchQuery(PENDING_RUN_SOURCE);

    await ingestionPage.sourcesTab.selectResultStatusFilter('PENDING');

    await ingestionPage.sourcesTab.expectSourceVisible(PENDING_RUN_SOURCE);
    await ingestionPage.sourcesTab.expectLastRunShown(PENDING_RUN_SOURCE);
  });
});
