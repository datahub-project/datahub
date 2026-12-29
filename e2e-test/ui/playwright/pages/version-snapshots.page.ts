import { Locator, Page, expect } from '@playwright/test';

import { BasePage } from './base.page';
import { GraphQLHelper } from '../helpers/graphql-helper';
import type { DataHubLogger } from '../utils/logger';

const CREATE_SNAPSHOT = `
  mutation createVersionSnapshot($input: CreateVersionSnapshotInput!) {
    createVersionSnapshot(input: $input) { version }
  }`;

const COUNT_VERSIONS = `
  query countVersions($urn: String!) {
    dataset(urn: $urn) {
      versionProperties { versionSet { versionsSearch(input: { query: "*" }) { total } } }
    }
  }`;

export class VersionSnapshotsPage extends BasePage {
  readonly versionsPopover: Locator;
  readonly versionsDrawer: Locator;
  readonly versionNotFoundToast: Locator;
  private readonly graphql: GraphQLHelper;

  constructor(page: Page, logger?: DataHubLogger, logDir?: string) {
    super(page, logger, logDir);
    this.versionsPopover = page.getByTestId('versions-preview-panel');
    this.versionsDrawer = page.getByRole('dialog').filter({ hasText: 'Versions' });
    this.versionNotFoundToast = page.getByText('Could not open version');
    this.graphql = new GraphQLHelper(page);
  }

  /** Creates the snapshots 1..count unless they exist, and waits until search lists them next to the live version. */
  async ensureSnapshots(urn: string, count: number): Promise<void> {
    for (let i = 1; i <= count; i++) {
      const input = { urn, snapshotVersion: { version: `${i}`, sortId: `${i}` } };
      const { errors } = await this.graphql.executeQuery(CREATE_SNAPSHOT, { input });
      expect(errors).toBeUndefined();
    }
    await expect(async () => {
      const response = await this.graphql.executeQuery(COUNT_VERSIONS, { urn });
      expect(response).toHaveProperty('data.dataset.versionProperties.versionSet.versionsSearch.total', count + 1);
    }).toPass({ timeout: 30000 });
  }

  async openDataset(urn: string, suffix = ''): Promise<void> {
    await this.navigate(`/dataset/${urn}${suffix}`);
  }

  versionPill(label: string): Locator {
    return this.page.getByTestId('entity-header-test-id').getByText(label, { exact: true });
  }

  async openVersionsDrawer(): Promise<void> {
    await this.openHeaderMenu();
    await this.page.getByText('Show Versions').click();
  }

  async openHeaderMenu(): Promise<void> {
    await this.page.getByTestId('MoreVertOutlinedIcon').first().click();
  }
}
