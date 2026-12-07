/**
 * LineageV3Page — page object for lineageV3 graph and impact analysis interactions.
 *
 * Wraps lineage-v3 specific selectors and actions for:
 * - View switching (Impact Analysis ↔ Explorer/Graph)
 * - Direction filtering (Upstream/Downstream)
 * - Degree filtering (Direct/Indirect)
 * - Advanced search and filters
 * - Column-level lineage
 * - Manual lineage editing
 * - Time-range filtering
 * - Graph visualization and node expansion
 *
 * Extends LineageBasePage for shared lineage-graph selectors.
 */

import { Page, Locator, BrowserContext, expect } from '@playwright/test';
import { LineageBasePage } from './lineage-base.page';
import type { DataHubLogger } from '../utils/logger';
import { TIMEOUTS, LOAD_STATES } from '../utils/constants';
import { GraphQLHelper } from '../helpers/graphql-helper';

export class LineageV3Page extends LineageBasePage {
  readonly advSearchAddFilterButton: Locator;
  readonly advSearchAddFilterSelect: Locator;
  readonly explorerViewButton: Locator;
  readonly lineageTab: Locator;
  readonly columnShipmentInfo: Locator;
  readonly columnFieldBar: Locator;
  readonly creatingCsvText: Locator;
  readonly selectColumnDropdownButton: Locator;
  readonly columnSelectVirtualList: Locator;
  readonly page: Page;

  constructor(page: Page, logger?: DataHubLogger, logDir?: string) {
    super(page, logger, logDir);
    this.page = page;
    this.advSearchAddFilterButton = page.getByTestId('search-results-advanced-search');
    this.advSearchAddFilterSelect = page.getByTestId('adv-search-add-filter-select');
    this.explorerViewButton = page.getByTestId('lineage-view-explorer-btn');
    this.lineageTab = page.getByTestId('Lineage-entity-tab-header');
    this.columnShipmentInfo = page.getByTestId('column-shipment_info');
    this.columnFieldBar = page.getByTestId('column-field_bar');
    this.creatingCsvText = page.getByText('Creating CSV');
    this.selectColumnDropdownButton = page.getByTestId('column-selector-dropdown');
    // eslint-disable-next-line playwright/no-raw-locators -- RC virtual list component uses class-based selector; no semantic API
    this.columnSelectVirtualList = page.locator('.rc-virtual-list');
  }

  // ── Private Helpers ────────────────────────────────────────────────────────
  // Encapsulate inline selectors for dynamic/filtered locators.

  /**
   * Get first occurrence of text (isolates result list from headers).
   */
  private getFirstResultText(text: string): Locator {
    // eslint-disable-next-line playwright/no-nth-methods -- Encapsulated helper; first() isolates result list text from headers/filters
    return this.page.getByText(text).first();
  }

  /**
   * Result card in a lineage results list, matched by entity URN. Scoped to the results list so
   * graph nodes, headers and sidebar sections showing the same entity do not match. Titles are not
   * reliable here: data jobs without a name render their URN with an empty title attribute.
   */
  private getLineageListResult(list: Locator, urn: string): Locator {
    return list.getByTestId(`search-result-row-${urn}`);
  }

  /** The main Lineage tab list; the sidebar Lineage tab renders the same list but ignores the time range. */
  private getImpactAnalysisResult(urn: string): Locator {
    const mainTabListSelector =
      '[data-testid="embedded-list-search-results"]:not([data-testid="entity-profile-sidebar"] *)';
    // eslint-disable-next-line playwright/no-raw-locators -- No test id wraps the main-tab list; exclude the sidebar copy by ancestry
    const mainTabList = this.page.locator(mainTabListSelector);
    return this.getLineageListResult(mainTabList, urn);
  }

  private getSidebarLineageResult(urn: string): Locator {
    const sidebarList = this.page.getByTestId('entity-profile-sidebar').getByTestId('embedded-list-search-results');
    return this.getLineageListResult(sidebarList, urn);
  }

  // ── Advanced Search and Filtering ───────────────────────────────────────────

  /**
   * Open the advanced filter panel.
   */
  async openAdvancedFilter(): Promise<void> {
    await this.advSearchAddFilterButton.waitFor({
      state: 'visible',
      timeout: TIMEOUTS.MEDIUM,
    });
    await this.advSearchAddFilterButton.click();
  }

  /**
   * Click the Add Filter button to show filter options.
   */
  async clickAddFilter(): Promise<void> {
    await this.advSearchAddFilterSelect.click();
    await this.filterByDescriptionOption.waitFor({ state: 'visible', timeout: TIMEOUTS.MEDIUM });
  }

  /**
   * Add a description filter with the given text.
   */
  async addDescriptionFilter(text: string): Promise<void> {
    await this.openAdvancedFilter();
    await this.clickAddFilter();
    await this.clickFilterByDescription();
    await this.typeFilterText(text);
    // Callers assert on the filtered results, and the unfiltered ones are still on screen until
    // the filtered lineage search returns.
    const filtered = new GraphQLHelper(this.page).waitForGraphQLResponse('searchAcrossLineage', (variables) =>
      JSON.stringify(variables).includes(text),
    );
    await this.confirmFilterText();
    await filtered;
  }

  // ── Time-Range Filtering ────────────────────────────────────────────────────

  /**
   * Navigate to lineage with time-range parameters.
   */
  async goToLineageWithTimeRange(
    entityType: string,
    urn: string,
    startTimeMillis: number,
    endTimeMillis: number,
  ): Promise<void> {
    await this.navigate(
      `/${entityType}/${urn}/Lineage?start_time_millis=${startTimeMillis}&end_time_millis=${endTimeMillis}`,
    );
    await this.page.waitForLoadState(LOAD_STATES.DOMCONTENTLOADED);
  }

  /**
   * Navigate to lineage graph view with time-range parameters.
   * Waits for the graph to render after navigation.
   */
  async goToLineageGraphWithTimeRange(
    entityType: string,
    urn: string,
    startTimeMillis: number,
    endTimeMillis: number,
  ): Promise<void> {
    await this.goToLineageWithTimeRange(entityType, urn, startTimeMillis, endTimeMillis);
    // Switch to explorer/graph view if available (handles both compact and full-width modes)
    const explorerButtonExists = await this.explorerViewButton.isVisible().catch(() => false);
    if (explorerButtonExists) {
      await this.explorerViewButton.click();
    }
    // Wait for graph to render - this ensures ReactFlow nodes are ready
    await this.waitForGraphToRender();
  }

  // ── Graph Visualization (V3 specific) ────────────────────────────────────────

  /**
   * Wait for the graph to fully render with at least one node.
   */
  async waitForGraphToRender(): Promise<void> {
    // eslint-disable-next-line playwright/no-raw-locators,playwright/no-nth-methods -- Data attribute prefix match; first() selects first node
    await this.page.locator('[data-testid^="rf__node-"]').first().waitFor({ timeout: TIMEOUTS.EXTRA_LONG });
  }

  /**
   * Check if edges are visible in the graph.
   */
  async areGraphEdgesVisible(): Promise<boolean> {
    // eslint-disable-next-line playwright/no-raw-locators -- Data attribute prefix match for ReactFlow edges
    const count = await this.page.locator('[data-testid^="rf__edge-"]').count();
    return count > 0;
  }

  /**
   * Get Locator for a specific ReactFlow node by URN (for assertion in tests).
   */
  getReactFlowNodeByUrn(urn: string) {
    return this.page.getByTestId(new RegExp(`^rf__node-${urn.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}`));
  }

  /**
   * Get locator for a specific column within a node.
   * Used for verifying column visibility in column-level lineage tests.
   */
  getColumnLocatorInNode(nodeLocator: Locator, columnName: string): Locator {
    return nodeLocator.getByText(columnName, { exact: true });
  }

  // ── Graph Node Selection (V3-specific) ──────────────────────────────────────

  /**
   * Check that a dataset node is visible in the graph by matching its text content.
   * Uses auto-retry via expect() (like Cypress .should("be.visible")).
   * Scopes to graph nodes which display the dataset path.
   */
  async checkDatasetNodeVisible(datasetPath: string, timeout: number = TIMEOUTS.LONG): Promise<void> {
    const escapedPath = datasetPath.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const textLocator = this.page.getByText(new RegExp(`^${escapedPath}$`, 'i'));

    const nodeLocator = this.page.getByRole('button', { pressed: false }).filter({ has: textLocator });

    await expect(nodeLocator).toBeVisible({ timeout });
  }

  /**
   * Check that a dataset node is hidden in the graph by its text content.
   * Uses auto-retry via expect() (like Cypress .should("not.be.visible")).
   */
  async checkDatasetNodeHidden(datasetPath: string, timeout: number = TIMEOUTS.MEDIUM): Promise<void> {
    const escapedPath = datasetPath.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const textLocator = this.page.getByText(new RegExp(`^${escapedPath}$`, 'i'));

    const nodeLocator = this.page.getByRole('button', { pressed: false }).filter({ has: textLocator });

    await expect(nodeLocator).not.toBeVisible({ timeout });
  }

  /**
   * Download CSV file with given filename.
   * Returns the path to the downloaded file for further processing.
   */
  async downloadCSV(context: BrowserContext, filename: string): Promise<string> {
    const downloadPromise = context.waitForEvent('download');
    await expect(this.downloadCsvButton).toBeVisible({ timeout: TIMEOUTS.LONG });
    await this.downloadCsvButton.click();

    await expect(this.downloadCsvInput).toBeVisible({ timeout: TIMEOUTS.LONG });
    await this.downloadCsvInput.fill(filename);
    await this.csvModalDownloadButton.click();

    await expect(this.creatingCsvText).not.toBeVisible({ timeout: TIMEOUTS.LONG });

    const download = await downloadPromise;
    const downloadPath = await download.path();
    return downloadPath!;
  }

  // ── Impact Analysis and Column Lineage Navigation ────────────────────────

  /**
   * Click the lineage tab in the entity page.
   */
  async clickLineageTab(): Promise<void> {
    await this.lineageTab.click();
    await this.page.waitForLoadState(LOAD_STATES.DOMCONTENTLOADED);
    await this.waitForViewportToSettle();
  }

  /**
   * Get search result row by dataset URN.
   */
  getSearchResultRow(urn: string): Locator {
    return this.page.getByTestId(`search-result-row-${urn}`);
  }

  /**
   * Get displayed column element from a search result row.
   */
  getDisplayedColumnInResultRow(resultRow: Locator, columnName: string): Locator {
    return resultRow.getByTestId(`displayed-column-${columnName}`);
  }

  /**
   * Get displayed column by name from a search result row.
   */
  getDisplayedColumnByName(resultRow: Locator, columnName: string): Locator {
    return this.getDisplayedColumnInResultRow(resultRow, columnName);
  }

  /**
   * Open a dataset's Lineage tab by deep link.
   *
   * Deliberately not "bare /dataset/<urn> then click the tab": a bare URL lands on the Summary
   * tab (datasetSummaryPageV1), whose Lineage module mounts its own LineageExplorer, and antd
   * keeps inactive tab panes mounted. Clicking into Lineage then leaves a second, hidden graph
   * in the DOM, so every rf__node-/rf__edge- locator matches two elements (the hidden one first).
   */
  async navigateToDatasetLineage(urn: string): Promise<void> {
    await this.navigate(`/dataset/${urn}/Lineage`);
    await this.page.waitForLoadState(LOAD_STATES.DOMCONTENTLOADED);
    await this.waitForViewportToSettle();
  }

  /**
   * Verify column SVG color state (fill or stroke attribute).
   * Used to verify that a column has a visual indicator when selected.
   */
  async verifyColumnSvgColorState(
    nodeLocator: Locator,
    columnName: string,
    attribute: 'fill' | 'stroke',
    shouldNotBeDefault: boolean,
  ): Promise<void> {
    const defaultValue = attribute === 'fill' ? 'white' : 'transparent';
    const columnLocator = nodeLocator.getByTestId(`column-${columnName}`);
    // eslint-disable-next-line playwright/no-nth-methods,playwright/no-raw-locators -- XPath parent traversal and CSS selector for SVG attribute verification; icon is nested within column wrapper
    const svgElement = columnLocator.locator('..').locator('svg, circle, path').first();

    if (shouldNotBeDefault) {
      await expect(svgElement).not.toHaveAttribute(attribute, defaultValue);
    } else {
      await expect(svgElement).toHaveAttribute(attribute, defaultValue);
    }
  }

  /**
   * Select column from dropdown in impact analysis view.
   * Overrides v2 to add exact text matching for nested columns.
   */
  async selectColumnFromDropdown(columnName: string): Promise<void> {
    await this.selectColumnDropdownButton.click({ timeout: TIMEOUTS.MEDIUM });
    await this.columnSelectVirtualList.getByText(columnName, { exact: true }).click({ timeout: TIMEOUTS.MEDIUM });
  }

  // ── Contract lineage control (shown when the filter-node flag is off) ───────
  // Pagination/search lives on the expand/contract button, revealed as a panel on hover.

  private static directionEnum(direction: 'up' | 'down'): 'UPSTREAM' | 'DOWNSTREAM' {
    return direction === 'up' ? 'UPSTREAM' : 'DOWNSTREAM';
  }

  getContractControl(nodeUrn: string, direction: 'up' | 'down'): Locator {
    return this.page.getByTestId(`contract-lineage-control-${nodeUrn}-${LineageV3Page.directionEnum(direction)}`);
  }

  async checkContractControlExists(nodeUrn: string, direction: 'up' | 'down'): Promise<void> {
    await expect(this.getContractControl(nodeUrn, direction)).toBeAttached({ timeout: TIMEOUTS.LONG });
  }

  /** Assert the "shown/total" count rendered on the contract button, e.g. "4/6". */
  async checkChildrenShown(nodeUrn: string, direction: 'up' | 'down', text: string): Promise<void> {
    const dir = LineageV3Page.directionEnum(direction);
    await expect(
      this.getContractControl(nodeUrn, direction).getByTestId(`children-shown-${nodeUrn}-${dir}`),
    ).toHaveText(text, { timeout: TIMEOUTS.LONG });
  }

  /** Hover the contract control to reveal its search/pagination panel. */
  async openContractControlPanel(nodeUrn: string, direction: 'up' | 'down'): Promise<void> {
    await this.getContractControl(nodeUrn, direction).hover();
  }

  /** Type into the contract control's child search box (opens the panel first). */
  async filterContractControlChildren(nodeUrn: string, direction: 'up' | 'down', query: string): Promise<void> {
    await this.openContractControlPanel(nodeUrn, direction);
    const input = this.getContractControl(nodeUrn, direction).getByTestId('search-input');
    await input.clear();
    await input.fill(query);
  }

  async clearContractControlFilter(nodeUrn: string, direction: 'up' | 'down'): Promise<void> {
    await this.openContractControlPanel(nodeUrn, direction);
    await this.getContractControl(nodeUrn, direction).getByTestId('search-input').clear();
  }

  async checkContractControlMatches(nodeUrn: string, direction: 'up' | 'down', matchesNumber: string): Promise<void> {
    const label = matchesNumber === '1' ? '1 match' : `${matchesNumber} matches`;
    await expect(this.getContractControl(nodeUrn, direction).getByTestId('matches')).toHaveText(label, {
      timeout: TIMEOUTS.MEDIUM,
    });
  }

  async checkContractControlPlatformCounter(
    nodeUrn: string,
    direction: 'up' | 'down',
    platformLabel: string,
    value: string,
  ): Promise<void> {
    await expect(
      this.getContractControl(nodeUrn, direction).getByTestId(`filter-counter-platform-${platformLabel}`),
    ).toHaveText(value, { timeout: TIMEOUTS.MEDIUM });
  }

  async contractControlShowMore(nodeUrn: string, direction: 'up' | 'down'): Promise<void> {
    await this.openContractControlPanel(nodeUrn, direction);
    await this.getContractControl(nodeUrn, direction).getByTestId('show-more').click();
  }

  /**
   * Click show-more until the count reaches `expected`. A click is only re-sent while the count still reads `from`
   * after a long wait, so a click that registered but rendered late is not sent twice and can't double-advance.
   */
  async contractControlShowMoreUntil(
    nodeUrn: string,
    direction: 'up' | 'down',
    from: string,
    expected: string,
  ): Promise<void> {
    const count = this.getContractControl(nodeUrn, direction).getByTestId(
      `children-shown-${nodeUrn}-${LineageV3Page.directionEnum(direction)}`,
    );
    await expect(async () => {
      if ((await count.textContent())?.trim() === from) {
        await this.openContractControlPanel(nodeUrn, direction);
        await this.getContractControl(nodeUrn, direction).getByTestId('show-more').click({ timeout: 2_000 });
      }
      await expect(count).toHaveText(expected, { timeout: TIMEOUTS.MEDIUM });
    }).toPass({ timeout: TIMEOUTS.LONG * 2 });
  }

  // show-less and show-all are revealed only while the show-more button is hovered.
  async contractControlShowLess(nodeUrn: string, direction: 'up' | 'down'): Promise<void> {
    await this.openContractControlPanel(nodeUrn, direction);
    const control = this.getContractControl(nodeUrn, direction);
    await control.getByTestId('show-max-wrapper').hover();
    await control.getByTestId('show-less').click();
  }

  async contractControlShowAll(nodeUrn: string, direction: 'up' | 'down'): Promise<void> {
    await this.openContractControlPanel(nodeUrn, direction);
    const control = this.getContractControl(nodeUrn, direction);
    await control.getByTestId('show-max-wrapper').hover();
    await control.getByTestId('show-all').click();
  }

  // ── Result and Text Utilities ──────────────────────────────────────────────

  /**
   * Expect result text visible (first occurrence, supports RegExp).
   */
  async expectResultTextVisible(text: string | RegExp, timeout: number = TIMEOUTS.MEDIUM): Promise<void> {
    if (typeof text === 'string') {
      await expect(this.getFirstResultText(text)).toBeVisible({ timeout });
    } else {
      // eslint-disable-next-line playwright/no-nth-methods -- Encapsulated regex text selection
      await expect(this.page.getByText(text).first()).toBeVisible({ timeout });
    }
  }

  /**
   * Expect result text hidden (first occurrence).
   */
  async expectResultTextHidden(text: string, timeout: number = TIMEOUTS.SHORT): Promise<void> {
    await expect(this.getFirstResultText(text)).not.toBeVisible({ timeout });
  }

  /**
   * Expect result text not visible (first occurrence).
   */
  async expectResultTextNotVisible(text: string, timeout: number = TIMEOUTS.SHORT): Promise<void> {
    await expect(this.getFirstResultText(text)).not.toBeVisible({ timeout });
  }

  async expectImpactAnalysisResultVisible(urn: string, timeout: number = TIMEOUTS.EXTRA_LONG): Promise<void> {
    await expect(this.getImpactAnalysisResult(urn)).toBeVisible({ timeout });
  }

  /**
   * An absence check passes at once against a list that has not loaded yet, so call this only
   * after expectImpactAnalysisResultVisible has matched an entity from the same response.
   */
  async expectImpactAnalysisResultAbsent(urn: string): Promise<void> {
    await expect(this.getImpactAnalysisResult(urn)).toHaveCount(0);
  }

  async expectGraphNodeVisible(urn: string, timeout: number = TIMEOUTS.EXTRA_LONG): Promise<void> {
    await expect(this.getReactFlowNodeByUrn(urn)).toBeVisible({ timeout });
  }

  /** Same precondition as expectImpactAnalysisResultAbsent. */
  async expectGraphNodeAbsent(urn: string): Promise<void> {
    await expect(this.getReactFlowNodeByUrn(urn)).toHaveCount(0);
  }

  async expectSidebarLineageResultVisible(urn: string, timeout: number = TIMEOUTS.EXTRA_LONG): Promise<void> {
    await expect(this.getSidebarLineageResult(urn)).toBeVisible({ timeout });
  }

  /** Same precondition as expectImpactAnalysisResultAbsent. */
  async expectSidebarLineageResultAbsent(urn: string): Promise<void> {
    await expect(this.getSidebarLineageResult(urn)).toHaveCount(0);
  }

  /**
   * Click on a text element (e.g., degree filter button).
   */
  async clickText(text: string): Promise<void> {
    await this.page.getByText(text).click();
  }

  /**
   * Expect text visible with optional exact matching.
   */
  async expectTextVisible(
    text: string | RegExp,
    timeout: number = TIMEOUTS.MEDIUM,
    options?: { exact?: boolean },
  ): Promise<void> {
    await expect(this.page.getByText(text, options)).toBeVisible({ timeout });
  }

  /**
   * Expect text not visible with optional exact matching.
   */
  async expectTextNotVisible(
    text: string | RegExp,
    timeout: number = TIMEOUTS.SHORT,
    options?: { exact?: boolean },
  ): Promise<void> {
    await expect(this.page.getByText(text, options)).not.toBeVisible({ timeout });
  }
}
