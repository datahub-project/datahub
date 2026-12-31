import type { Page, Locator } from '@playwright/test';
import { expect } from '@playwright/test';
import { BasePage } from './base.page';
import type { DataHubLogger } from '../utils/logger';
import { TIMEOUTS, LOAD_STATES, DEFAULT_TIMEOUT } from '../utils/constants';

const TRACKING_ENDPOINT = '/openapi/v1/tracking/track';
const SECTION_VIEW_EVENT_TYPE = 'EntitySectionViewEvent';
// Usage events reach the analytics index asynchronously (Kafka, then a batched ES write),
// so the analytics page can load before the event is searchable.
const ANALYTICS_INDEX_POLL_INTERVALS = [1000, 2000, 3000, 5000];

/**
 * Analytics page object — semantic methods for core workflows.
 *
 * Methods combine related operations (navigation + verification) to reduce redundancy.
 */
export class AnalyticsPage extends BasePage {
  private readonly entityHeader: Locator;
  private readonly landscapeSummarySection: Locator;
  private readonly tabViewsChart: Locator;

  constructor(
    readonly page: Page,
    protected readonly logger?: DataHubLogger,
    protected readonly logDir?: string,
  ) {
    super(page, logger, logDir);
    this.entityHeader = this.page.getByTestId('entity-header-test-id');
    this.landscapeSummarySection = this.page.getByTestId('analytics-landscape-summary');
    this.tabViewsChart = this.page.getByTestId('analytics-tab-views-by-entity-type-(past-week)');
  }

  // Helper selectors for dynamic elements
  private getTabSelector(tabName: string): Locator {
    return this.page.getByRole('tab', { name: tabName });
  }

  private getLegendItemSelector(tabName: string): Locator {
    return this.page.getByTestId(`analytics-entity-type-${tabName.toLowerCase()}`);
  }

  /**
   * Navigate to chart and wait for load.
   */
  async goToChart(urn: string): Promise<void> {
    this.logger?.step('navigate to chart', { urn });
    await this.navigate(`/chart/${urn}`);
    await this.page.waitForLoadState(LOAD_STATES.NETWORKIDLE);
  }

  /**
   * Navigate to analytics page and wait for load.
   */
  async goToAnalytics(): Promise<void> {
    this.logger?.step('navigate to analytics', {});
    await this.navigate('/analytics');
    await this.page.waitForLoadState(LOAD_STATES.NETWORKIDLE);
  }

  /**
   * Verify chart title is visible in entity header.
   */
  async verifyChartTitle(title: string): Promise<void> {
    this.logger?.step('verify chart title', { title });
    await expect(this.entityHeader.getByText(title)).toBeVisible({ timeout: TIMEOUTS.MEDIUM });
  }

  /**
   * Verify Data Landscape Summary section is visible.
   */
  async verifyLandscapeSummaryVisible(): Promise<void> {
    this.logger?.step('verify landscape summary visible', {});
    await expect(this.landscapeSummarySection).toBeVisible({ timeout: TIMEOUTS.SHORT });
  }

  /**
   * Click on entity tab (e.g., Dashboards, Summary) and wait until GMS has accepted its tracking event.
   */
  async clickTab(tabName: string): Promise<void> {
    this.logger?.step('click tab', { tabName });
    const tab = this.getTabSelector(tabName);
    // Entity tabs are disabled when they have no content (e.g. Dashboards with no containing dashboard).
    await expect(tab).toBeEnabled();
    const trackResponse = this.page.waitForResponse(
      (response) => {
        if (!response.url().includes(TRACKING_ENDPOINT)) return false;
        const body = response.request().postDataJSON();
        return body?.type === SECTION_VIEW_EVENT_TYPE && body?.section === tabName.toLowerCase();
      },
      { timeout: TIMEOUTS.MEDIUM },
    );
    await tab.click();
    expect((await trackResponse).ok()).toBe(true);
  }

  /**
   * Verify tab interaction appears in the Tab Views chart legend (indicates tab click was tracked).
   * The charts query runs once per page load, so reload until the event has been indexed.
   */
  async verifyTabInteractionTracked(tabName: string): Promise<void> {
    this.logger?.step('verify tab interaction tracked', { tabName });
    const legendItem = this.getLegendItemSelector(tabName);
    await expect(async () => {
      await this.goToAnalytics();
      await expect(this.tabViewsChart).toBeVisible({ timeout: TIMEOUTS.SHORT });
      await expect(legendItem).toBeVisible({ timeout: TIMEOUTS.SHORT });
    }).toPass({ timeout: DEFAULT_TIMEOUT, intervals: ANALYTICS_INDEX_POLL_INTERVALS });
  }
}
