import { test, expect } from '../../fixtures/base-test';
import { VersionSnapshotsPage } from '../../pages/version-snapshots.page';
import { DomainTag } from '../../utils/test-tags';

test.use({ featureName: 'version-snapshots' });

const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,snapshot_links_dataset,PROD)';

test.describe('version snapshot links', () => {
  // Both tests create the same snapshots, so they run one after the other.
  test.describe.configure({ mode: 'default' });

  let versions: VersionSnapshotsPage;

  test.beforeEach(async ({ page, logger, logDir }) => {
    versions = new VersionSnapshotsPage(page, logger, logDir);
    await versions.ensureSnapshots(DATASET_URN, 2);
  });

  test('the live version is labelled and listed first', { tag: [DomainTag.Catalog] }, async () => {
    await versions.openDataset(DATASET_URN);

    await versions.versionPill('Live').click();
    await expect(versions.versionsPopover).toContainText(/Live.*Viewing.*2.*Latest version.*1/);

    await versions.openVersionsDrawer();
    await expect(versions.versionsDrawer.getByRole('row')).toContainText(['Name', 'Live', 'Latest version', '1']);
  });

  test('?version= opens that version on the same tab', { tag: [DomainTag.Catalog] }, async ({ page }) => {
    await versions.openDataset(DATASET_URN, '/Columns?version=1');

    await expect(versions.versionPill('1')).toBeVisible();
    await expect(page).toHaveURL(/\/Columns(?!.*version=)/);

    await versions.openDataset(DATASET_URN, '?version=missing');

    await expect(versions.versionNotFoundToast).toBeVisible();
    await expect(versions.versionPill('Live')).toBeVisible();
  });
});
