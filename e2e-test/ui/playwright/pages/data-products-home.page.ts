/**
 * DataProductsHomePage — the Data Products page (`/marketplace`): its sidebar tree, the create
 * buttons, and the create form (CreateMarketplaceDataProductModal).
 *
 * The sidebar tree also stays on screen on a Data Product's profile, so the tree locators work
 * there too.
 */

import { type Locator, type Page, type Request, expect } from '@playwright/test';
import { BasePage } from './base.page';
import {
  DataProductFormComponent,
  type DataProductMutationInput,
  operationInput,
} from './common/data-product-form.component';
import type { DataHubLogger } from '../utils/logger';
import { TIMEOUTS } from '../utils/constants';

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

export class DataProductsHomePage extends BasePage {
  readonly pageRoot: Locator;
  readonly sidebarCreateButton: Locator;
  readonly headerCreateButton: Locator;
  readonly sidebarTree: Locator;
  /** Every Data Product row in the tree, roots and expanded children alike. */
  readonly treeProductRows: Locator;
  readonly modal: Locator;
  readonly form: DataProductFormComponent;
  readonly nameInput: Locator;
  readonly domainPicker: Locator;
  readonly domainPlaceholder: Locator;
  readonly domainSearchInput: Locator;
  readonly parentSelect: Locator;
  readonly createSubmit: Locator;
  readonly cancelButton: Locator;
  readonly tooltip: Locator;

  constructor(page: Page, logger?: DataHubLogger, logDir?: string) {
    super(page, logger, logDir);
    this.pageRoot = page.getByTestId('marketplace-main-content');
    this.sidebarCreateButton = page.getByTestId('create-marketplace-data-product-button');
    // PageTitle's action button takes no test id.
    this.headerCreateButton = page
      .getByTestId('marketplace-main-content')
      .getByRole('button', { name: 'Create Data Product' });
    this.sidebarTree = page.getByTestId('marketplace-sidebar-tree');
    this.treeProductRows = this.sidebarTree.getByTestId(/^marketplace-sidebar-product-urn:li:dataProduct:/);
    this.tooltip = page.getByRole('tooltip');
    // The test id sits on antd's modal root, which Playwright reports as hidden; the dialog is inside.
    this.modal = page.getByTestId('create-marketplace-data-product-modal').getByRole('dialog');
    this.form = new DataProductFormComponent(page, this.modal);
    this.nameInput = this.form.nameInput;
    // DomainSelector takes no test id. Its label opens it, and its placeholder shows while nothing is picked.
    this.domainPicker = this.modal.getByText('Domain', { exact: true });
    this.domainPlaceholder = this.modal.getByText('Select domain', { exact: true });
    this.domainSearchInput = page.getByPlaceholder('Search all domains...');
    this.parentSelect = this.form.parentSelect;
    this.createSubmit = this.form.submitButton;
    this.cancelButton = this.form.cancelButton;
  }

  /** A Data Product's row in the sidebar tree. */
  treeProduct(urn: string): Locator {
    return this.sidebarTree.getByTestId(`marketplace-sidebar-product-${urn}`);
  }

  /** The expand / collapse caret of a tree row; only rows with children have one. */
  treeProductToggle(urn: string): Locator {
    return this.treeProduct(urn).getByRole('button', { name: /^(Expand|Collapse)$/ });
  }

  /** A Domain option in the picker: `parent-option-<urn>` when it has subdomains, `child-option-<urn>` otherwise. */
  domainOption(domainUrn: string): Locator {
    return this.page.getByTestId(new RegExp(`-option-${escapeRegExp(domainUrn)}$`));
  }

  async goto(): Promise<void> {
    await this.navigate('/marketplace');
    await expect(this.pageRoot).toBeVisible({ timeout: TIMEOUTS.LONG });
    await expect(this.sidebarCreateButton).toBeVisible({ timeout: TIMEOUTS.LONG });
  }

  async openCreateForm(): Promise<void> {
    await this.sidebarCreateButton.click();
    await expect(this.modal).toBeVisible({ timeout: TIMEOUTS.MEDIUM });
  }

  async fillName(name: string): Promise<void> {
    await this.form.fillName(name);
  }

  /** Pick a Domain. Search reads the index, which can lag a write, so retype until it is offered. */
  async selectDomain(domainUrn: string, domainName: string): Promise<void> {
    const option = this.domainOption(domainUrn);
    await expect(async () => {
      if (!(await this.domainSearchInput.isVisible())) {
        await this.domainPicker.click();
      }
      await this.domainSearchInput.fill('');
      await this.domainSearchInput.fill(domainName);
      await expect(option).toBeVisible({ timeout: TIMEOUTS.SHORT });
    }).toPass({ timeout: TIMEOUTS.TEST_LONG });
    await option.click();
    await expect(this.domainSearchInput).toBeHidden({ timeout: TIMEOUTS.SHORT });
    await this.expectDomainSelected(domainName);
  }

  async selectParent(parentUrn: string, parentName: string): Promise<void> {
    await this.form.selectParent(parentUrn, parentName);
  }

  async expectDomainSelected(domainName: string): Promise<void> {
    await expect(this.domainPlaceholder).toBeHidden();
    await expect(this.modal).toContainText(domainName);
  }

  async expectNoDomainSelected(): Promise<void> {
    await expect(this.domainPlaceholder).toBeVisible();
  }

  async expectNoParentSelected(): Promise<void> {
    await expect(this.parentSelect).toContainText('Select a parent data product');
  }

  /** Click Create, wait for `createDataProduct`, and return the new urn with the input that was sent. */
  async submitCreate(): Promise<{ urn: string; input: DataProductMutationInput }> {
    const responsePromise = this.form.waitForOperation('createDataProduct');
    await this.createSubmit.click();
    const response = await responsePromise;
    const body = (await response.json()) as { data?: { createDataProduct?: { urn?: string } }; errors?: unknown[] };
    const urn = body.data?.createDataProduct?.urn;
    if (!urn) {
      throw new Error(`createDataProduct returned no URN: ${JSON.stringify(body)}`);
    }
    return { urn, input: operationInput(response) };
  }

  /**
   * Count the GraphQL requests for an operation until `stop()` is called. `stop()` removes the
   * listener and returns the final count.
   */
  countOperationRequests(operationName: string): { stop: () => number } {
    let count = 0;
    const onRequest = (request: Request): void => {
      if (!request.url().includes('/graphql')) return;
      const body = request.postDataJSON() as { operationName?: string } | null;
      if (body?.operationName === operationName) count += 1;
    };
    this.page.on('request', onRequest);
    return {
      stop: () => {
        this.page.off('request', onRequest);
        return count;
      },
    };
  }

  async expectCreatedToast(): Promise<void> {
    await this.toast.expectVisible('Created Data Product!', { timeout: TIMEOUTS.LONG });
  }

  /**
   * Hover a control and check its tooltip. Disabled buttons get no pointer events, so their tooltip
   * listens on a wrapping span; `force` hovers the button's box regardless.
   */
  async expectTooltip(locator: Locator, text: string): Promise<void> {
    await locator.hover({ force: true });
    await expect(this.tooltip.filter({ hasText: text })).toBeVisible({ timeout: TIMEOUTS.SHORT });
    await this.page.mouse.move(0, 0);
  }

  /**
   * Scroll the tree until a row is rendered. Root rows load 50 at a time, sorted by name, and the
   * next page loads when the end of the list scrolls into view, so on a stack with many Data Products
   * a row may not be in the first page.
   */
  async scrollTreeTo(urn: string): Promise<void> {
    const row = this.treeProduct(urn);
    await expect(async () => {
      if ((await row.count()) > 0) return;
      // eslint-disable-next-line playwright/no-nth-methods -- the load-more sentinel has no test id and sits right after the last row
      await this.treeProductRows.last().scrollIntoViewIfNeeded();
      await expect(row).toBeAttached({ timeout: TIMEOUTS.SHORT });
    }).toPass({ timeout: TIMEOUTS.EXTRA_LONG });
    await row.scrollIntoViewIfNeeded();
  }

  async expectTreeProduct(urn: string): Promise<void> {
    await this.scrollTreeTo(urn);
    await expect(this.treeProduct(urn)).toBeVisible({ timeout: TIMEOUTS.LONG });
  }

  /** The parent row is expanded and the child row is shown in the tree. */
  async expectTreeChildUnderParent(parentUrn: string, childUrn: string): Promise<void> {
    await this.scrollTreeTo(parentUrn);
    await expect(this.treeProductToggle(parentUrn)).toHaveAttribute('aria-expanded', 'true', {
      timeout: TIMEOUTS.LONG,
    });
    await expect(this.treeProduct(childUrn)).toBeVisible({ timeout: TIMEOUTS.LONG });
  }

  async expectTreeChildUnderParentAfterReload(parentUrn: string, childUrn: string): Promise<void> {
    // The parent's expand toggle depends on a child count read from the search index, which can lag
    // the create and is fetched once per page load, so reload until the child is indexed.
    await expect(async () => {
      await this.reload();
      await this.scrollTreeTo(parentUrn);
      const toggle = this.treeProductToggle(parentUrn);
      await expect(toggle).toBeVisible({ timeout: TIMEOUTS.SHORT });
      if ((await toggle.getAttribute('aria-expanded')) !== 'true') {
        await toggle.click();
      }
      await expect(this.treeProduct(childUrn)).toBeVisible({ timeout: TIMEOUTS.SHORT });
    }).toPass({ timeout: TIMEOUTS.EXTRA_LONG });
  }
}
