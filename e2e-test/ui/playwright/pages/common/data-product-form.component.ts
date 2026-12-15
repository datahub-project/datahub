import { type Locator, type Page, type Response, expect } from '@playwright/test';
import { TIMEOUTS } from '../../utils/constants';

/** The `input` variables a create mutation was sent with. */
export type DataProductMutationInput = Record<string, unknown>;

/**
 * The fields and buttons shared by the two create-data-product modals: the one on the Data Products
 * page and the one on a Domain's Data Products tab. Both use the same test ids (`name-input`,
 * `submit-button`, `cancel-button`), so every locator is scoped to the modal's dialog.
 */
export class DataProductFormComponent {
  readonly nameInput: Locator;
  readonly parentSelect: Locator;
  readonly parentSelectDropdown: Locator;
  readonly parentSearchInput: Locator;
  readonly submitButton: Locator;
  readonly cancelButton: Locator;

  constructor(
    private readonly page: Page,
    readonly dialog: Locator,
  ) {
    this.nameInput = dialog.getByTestId('name-input');
    this.parentSelect = dialog.getByTestId('parent-data-product-select-base');
    // The select's dropdown renders in a portal outside the dialog.
    this.parentSelectDropdown = page.getByTestId('parent-data-product-select-dropdown');
    this.parentSearchInput = this.parentSelectDropdown.getByTestId('dropdown-search-input');
    this.submitButton = dialog.getByTestId('submit-button');
    this.cancelButton = dialog.getByTestId('cancel-button');
  }

  parentOption(parentUrn: string): Locator {
    return this.page.getByTestId(`parent-data-product-option-${parentUrn}`);
  }

  async fillName(name: string): Promise<void> {
    await this.nameInput.fill(name);
  }

  /** Pick a parent Data Product. Search reads the index, which can lag a write, so retype until it is offered. */
  async selectParent(parentUrn: string, parentName: string): Promise<void> {
    const option = this.parentOption(parentUrn);
    await expect(async () => {
      if (!(await this.parentSearchInput.isVisible())) {
        await this.parentSelect.click();
      }
      await this.parentSearchInput.fill('');
      await this.parentSearchInput.fill(parentName);
      await expect(option).toBeVisible({ timeout: TIMEOUTS.SHORT });
    }).toPass({ timeout: TIMEOUTS.TEST_LONG });
    await option.click();
    await expect(this.parentSelectDropdown).toBeHidden({ timeout: TIMEOUTS.SHORT });
    await expect(this.parentSelect).toContainText(parentName);
  }

  /** The next response for a GraphQL operation sent from this page. */
  waitForOperation(operationName: string): Promise<Response> {
    return this.page.waitForResponse((r) => {
      if (!r.url().includes('/graphql')) return false;
      const body = r.request().postDataJSON() as { operationName?: string } | null;
      return body?.operationName === operationName;
    });
  }
}

/** The `input` variable of the GraphQL request behind a response. */
export function operationInput(response: Response): DataProductMutationInput {
  const body = response.request().postDataJSON() as { variables?: { input?: DataProductMutationInput } };
  return body.variables?.input ?? {};
}
