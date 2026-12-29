/**
 * AccessManagementPage — page object for the Access tab on an entity profile, which lists the
 * external roles assigned to the entity and links out to where each role can be requested.
 */

import { Locator, Page, expect } from '@playwright/test';
import { BasePage } from './base.page';
import type { DataHubLogger } from '../utils/logger';
import { TIMEOUTS } from '../utils/constants';

export class AccessManagementPage extends BasePage {
  readonly accessTab: Locator;
  readonly propertiesTab: Locator;

  constructor(page: Page, logger?: DataHubLogger, logDir?: string) {
    super(page, logger, logDir);
    this.accessTab = page.getByTestId('Access-entity-tab-header');
    this.propertiesTab = page.getByTestId('Properties-entity-tab-header');
  }

  roleRow(roleName: string): Locator {
    return this.page.getByRole('row').filter({ hasText: roleName });
  }

  requestButton(roleName: string): Locator {
    return this.roleRow(roleName).getByRole('button', { name: 'Request access' });
  }

  async openProfile(entityPath: string, urn: string): Promise<void> {
    this.logger?.step('openProfile', { entityPath, urn });
    await this.navigate(`/${entityPath}/${encodeURIComponent(urn)}`);
    await expect(this.propertiesTab).toBeVisible({ timeout: TIMEOUTS.LONG });
  }

  async openAccessTab(): Promise<void> {
    this.logger?.step('openAccessTab');
    await this.accessTab.click();
  }

  async expectRequestableRole(roleName: string, description: string): Promise<void> {
    await expect(this.roleRow(roleName)).toBeVisible({ timeout: TIMEOUTS.LONG });
    await expect(this.roleRow(roleName)).toContainText(description);
    await expect(this.requestButton(roleName)).toBeEnabled();
  }

  /** Clicks Request and returns the page it opens. */
  async requestAccess(roleName: string): Promise<Page> {
    this.logger?.step('requestAccess', { roleName });
    const popup = this.page.waitForEvent('popup');
    await this.requestButton(roleName).click();
    return popup;
  }
}
