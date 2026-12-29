import { Locator, Page, expect } from '@playwright/test';

import { BasePage } from './base.page';
import { GraphQLHelper } from '../helpers/graphql-helper';
import type { DataHubLogger } from '../utils/logger';

const CREATE_SNAPSHOT = `
  mutation createVersionSnapshot($input: CreateVersionSnapshotInput!) {
    createVersionSnapshot(input: $input) { snapshot { urn } }
  }`;

const COUNT_VERSIONS = `
  query countVersions($urn: String!) {
    dataset(urn: $urn) {
      versionProperties { versionSet { versionsSearch(input: { query: "*" }) { total } } }
    }
  }`;

type CreateSnapshotResponse = {
  data: { createVersionSnapshot: { snapshot: { urn: string } } };
  errors?: unknown;
};

export class VersionSnapshotsPage extends BasePage {
  readonly versionsPopover: Locator;
  readonly versionsDrawer: Locator;
  readonly snapshotBanner: Locator;
  readonly liveVersionOnlyNotice: Locator;
  readonly addTagsButton: Locator;
  readonly columnDrawer: Locator;
  readonly addColumnTagsButton: Locator;
  readonly showVersionsMenuItem: Locator;
  readonly deprecateMenuItem: Locator;
  private readonly graphql: GraphQLHelper;

  constructor(page: Page, logger?: DataHubLogger, logDir?: string) {
    super(page, logger, logDir);
    this.versionsPopover = page.getByTestId('versions-preview-panel');
    this.versionsDrawer = page.getByRole('dialog').filter({ hasText: 'Versions' });
    this.snapshotBanner = page.getByTestId('version-snapshot-banner');
    this.liveVersionOnlyNotice = page.getByText('Not available for a version snapshot');
    this.addTagsButton = page.getByTestId('add-tags-button');
    this.columnDrawer = page.getByTestId('schema-field-drawer-content');
    this.addColumnTagsButton = this.columnDrawer.getByTestId('schema-field-add-tags-button');
    this.showVersionsMenuItem = page.getByText('Show Versions');
    this.deprecateMenuItem = page.getByTestId('entity-menu-deprecate-button');
    this.graphql = new GraphQLHelper(page);
  }

  /**
   * Creates the snapshots 1..count unless they exist, and waits until search lists them next to the live version.
   * Returns their URNs in that order.
   */
  async ensureSnapshots(urn: string, count: number): Promise<string[]> {
    const snapshotUrns: string[] = [];
    for (let i = 1; i <= count; i++) {
      const input = { urn, snapshotVersion: { version: `${i}`, sortId: `${i}` } };
      const { data, errors } = (await this.graphql.executeQuery(CREATE_SNAPSHOT, { input })) as CreateSnapshotResponse;
      expect(errors).toBeUndefined();
      snapshotUrns.push(data.createVersionSnapshot.snapshot.urn);
    }
    await expect(async () => {
      const response = await this.graphql.executeQuery(COUNT_VERSIONS, { urn });
      expect(response).toHaveProperty('data.dataset.versionProperties.versionSet.versionsSearch.total', count + 1);
    }).toPass({ timeout: 30000 });
    return snapshotUrns;
  }

  async openDataset(urn: string, tab = ''): Promise<void> {
    await this.navigate(`/dataset/${urn}/${tab}`);
  }

  async openColumn(urn: string, fieldPath: string): Promise<void> {
    await this.openDataset(urn, 'Columns');
    await this.page.getByTestId('schema-table').getByText(fieldPath, { exact: true }).click();
    await expect(this.columnDrawer).toBeVisible();
  }

  versionPill(label: string): Locator {
    return this.page.getByTestId('entity-header-test-id').getByText(label, { exact: true });
  }

  async openVersionsDrawer(): Promise<void> {
    await this.openHeaderMenu();
    await this.showVersionsMenuItem.click();
  }

  async openHeaderMenu(): Promise<void> {
    await this.page.getByTestId('MoreVertOutlinedIcon').first().click();
  }

  async viewLiveVersion(): Promise<void> {
    await this.snapshotBanner.getByText('View live version').click();
  }
}
