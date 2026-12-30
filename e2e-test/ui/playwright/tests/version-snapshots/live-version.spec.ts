import { test, expect } from '../../fixtures/base-test';
import { VersionSnapshotsPage } from '../../pages/version-snapshots.page';
import { DomainTag } from '../../utils/test-tags';

test.use({ featureName: 'version-snapshots' });

const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,live_version_dataset,PROD)';

test(
  'the live version is labelled and listed first',
  { tag: [DomainTag.Catalog] },
  async ({ page, logger, logDir }) => {
    const versions = new VersionSnapshotsPage(page, logger, logDir);
    await versions.ensureSnapshots(DATASET_URN, 2);
    await versions.openDataset(DATASET_URN);

    await versions.versionPill('Live').click();
    await expect(versions.versionsPopover).toContainText(/Live.*Viewing.*2.*Latest version.*1/);

    await versions.openVersionsDrawer();
    await expect(versions.versionsDrawer.getByRole('row')).toContainText(['Name', 'Live', 'Latest version', '1']);
  },
);
