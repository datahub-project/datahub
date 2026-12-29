import { test, expect } from '../../fixtures/base-test';
import { VersionSnapshotsPage } from '../../pages/version-snapshots.page';
import { DomainTag } from '../../utils/test-tags';

test.use({ featureName: 'version-snapshots' });

const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,snapshot_read_only_dataset,PROD)';

test.describe('read-only version snapshot', () => {
  // These tests create the same snapshot, so they run one after the other.
  test.describe.configure({ mode: 'default' });

  let versions: VersionSnapshotsPage;
  let snapshotUrn: string;

  test.beforeEach(async ({ page, logger, logDir }) => {
    versions = new VersionSnapshotsPage(page, logger, logDir);
    [snapshotUrn] = await versions.ensureSnapshots(DATASET_URN, 1);
  });

  test('a snapshot has no edit controls and links to the live version', { tag: [DomainTag.Catalog] }, async () => {
    await versions.openDataset(DATASET_URN);
    await expect(versions.addTagsButton).toBeVisible();

    await versions.openDataset(snapshotUrn);
    await expect(versions.snapshotBanner).toContainText('version 1');
    await expect(versions.addTagsButton).toBeHidden();

    await versions.openHeaderMenu();
    await expect(versions.showVersionsMenuItem).toBeVisible();
    await expect(versions.deprecateMenuItem).toBeHidden();

    await versions.viewLiveVersion();
    await expect(versions.versionPill('Live')).toBeVisible();
    await expect(versions.addTagsButton).toBeVisible();
  });

  test('a column of a snapshot has no edit controls', { tag: [DomainTag.Catalog] }, async () => {
    await versions.openColumn(DATASET_URN, 'order_id');
    await expect(versions.addColumnTagsButton).toBeVisible();

    await versions.openColumn(snapshotUrn, 'order_id');
    await expect(versions.addColumnTagsButton).toBeHidden();
  });

  test('a tab that only covers the live version says so', { tag: [DomainTag.Catalog] }, async () => {
    await versions.openDataset(snapshotUrn, 'Lineage');

    await expect(versions.snapshotBanner).toBeVisible();
    await expect(versions.liveVersionOnlyNotice).toBeVisible();
  });
});
