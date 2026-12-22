import { APIRequestContext, Locator, Page, Response, expect } from '@playwright/test';
import { BaseSettingsPage, type PageOptions } from './base.settings.page';
import { TOAST_MESSAGES } from './constants';
import { waitForSeededWritesToSettle } from '../../helpers/seeder-utils';
import { isDataHubGraphqlUrl } from '../../utils/api-mock';
import { DEFAULT_TIMEOUT, TIMEOUTS, gmsUrl } from '../../utils/constants';

// Post lists (settings table, home page) read post URNs from the search index, which trails
// writes and can fall far behind while another suite floods it. Reload until the post shows.
const INDEX_POLL_INTERVALS = [1000, 2000, 3000, 5000];
// How long to wait for the consumers to index a new post, behind whatever backlog is queued.
const INDEX_SETTLE_TIMEOUT_MS = 60_000;

export type HomePagePostsPageOptions = PageOptions & {
  /** GMS API context with auth, used to wait for a new post to be indexed. */
  gmsRequest?: APIRequestContext;
};

export class HomePagePostsPage extends BaseSettingsPage {
  private readonly managePostsContainer: Locator;
  private readonly createPostButton: Locator;
  private readonly postTypeAnnouncementTab: Locator;
  private readonly postTypePinnedLinkTab: Locator;
  private readonly titleInput: Locator;
  private readonly linkInput: Locator;
  private readonly mediaInput: Locator;
  private readonly submitCreateButton: Locator;
  private readonly submitUpdateButton: Locator;
  private readonly confirmButton: Locator;
  private readonly tableRows: Locator;
  private readonly menuEditItem: Locator;
  private readonly menuDeleteItem: Locator;
  private readonly v2HomePageAnnouncementsTab: Locator;
  private readonly gmsRequest?: APIRequestContext;

  constructor(page: Page, options?: HomePagePostsPageOptions) {
    super(page, options);
    this.gmsRequest = options?.gmsRequest;
    this.managePostsContainer = page.getByTestId('managePostsV2');
    this.createPostButton = page.getByTestId('posts-create-post-v2');
    this.postTypeAnnouncementTab = page.getByTestId('post-type-announcement');
    this.postTypePinnedLinkTab = page.getByTestId('post-type-pinned-link');
    this.titleInput = page.getByTestId('create-post-title');
    this.linkInput = page.getByTestId('create-post-link');
    this.mediaInput = page.getByTestId('create-post-media-location');
    this.submitCreateButton = page.getByTestId('create-post-button');
    this.submitUpdateButton = page.getByTestId('update-post-button');
    this.confirmButton = page.getByTestId('modal-confirm-button');
    this.tableRows = page.getByRole('row');
    this.menuEditItem = page.getByTestId('menu-item-edit');
    this.menuDeleteItem = page.getByTestId('menu-item-delete');
    this.v2HomePageAnnouncementsTab = page.getByTestId('v2-home-page-announcements');
  }

  async navigate(): Promise<void> {
    await this.page.goto('/settings/posts');
    await expect(this.managePostsContainer).toBeVisible();
    await expect(this.createPostButton).toBeVisible();
  }

  // ── Dynamic selectors for posts ──────────────────────────────────────────
  // These helpers create locators based on runtime data (post titles, etc.)
  private getPostRow(title: string): Locator {
    return this.tableRows.filter({ hasText: new RegExp(title, 'i') });
  }

  private getPostMenuButton(title: string): Locator {
    return this.getPostRow(title).getByTestId('dropdown-menu-item');
  }

  async openCreateForm(): Promise<void> {
    await this.createPostButton.waitFor({ state: 'visible' });
    await this.createPostButton.click();
    await expect(this.submitCreateButton).toBeVisible();
  }

  async selectPostType(type: 'Announcement' | 'Pinned Link'): Promise<void> {
    const tab = type === 'Announcement' ? this.postTypeAnnouncementTab : this.postTypePinnedLinkTab;
    await tab.click();
  }

  async verifyPinnedLinkOptionHidden(): Promise<void> {
    await expect(this.titleInput).toBeVisible();
    await expect(this.postTypePinnedLinkTab).toBeHidden();
  }

  async fillTitle(title: string): Promise<void> {
    await this.titleInput.clear();
    await this.titleInput.fill(title);
  }

  async fillLink(url: string): Promise<void> {
    await this.linkInput.clear();
    await this.linkInput.fill(url);
  }

  async fillMediaLocation(url: string): Promise<void> {
    await this.mediaInput.clear();
    await this.mediaInput.fill(url);
  }

  async submitCreate(): Promise<void> {
    await this.submitCreateButton.waitFor({ state: 'visible' });
    await this.submitCreateButton.click();
    await this.toast.expectVisibleThenHidden(TOAST_MESSAGES.CREATED_POST);
    await this.waitForPostIndexed();
  }

  /**
   * Wait until the consumers have processed the new post's write, however much is queued ahead
   * of it. The checks after this still reload until the post shows, for the index refresh.
   */
  private async waitForPostIndexed(): Promise<void> {
    if (!this.gmsRequest) return;
    const settled = await waitForSeededWritesToSettle(this.gmsRequest, gmsUrl(), {
      timeoutMs: INDEX_SETTLE_TIMEOUT_MS,
    });
    this.logger?.info('post write settled', settled);
  }

  async submitUpdate(): Promise<void> {
    await this.submitUpdateButton.waitFor({ state: 'visible' });
    await this.submitUpdateButton.click();
    // Wait for the toast first (confirms API call completed)
    // Then wait for networkidle to ensure page is fully updated
    await this.toast.expectVisibleThenHidden(TOAST_MESSAGES.UPDATED_POST);
    await this.page.waitForLoadState('networkidle');
  }

  async editPost(title: string): Promise<void> {
    const menuButton = this.getPostMenuButton(title);
    await menuButton.waitFor({ state: 'visible' });
    await menuButton.click();
    await this.menuEditItem.waitFor({ state: 'visible' });
    await this.menuEditItem.click();
    await expect(this.submitUpdateButton).toBeVisible();
  }

  async deletePost(title: string): Promise<void> {
    const menuButton = this.getPostMenuButton(title);
    await menuButton.waitFor({ state: 'visible' });
    await menuButton.click();
    await this.menuDeleteItem.waitFor({ state: 'visible' });
    await this.menuDeleteItem.click();
    // Navigating away before the response can cancel the delete request.
    const deleted = this.waitForMutation('deletePost');
    await this.confirmButton.click();
    const response = await deleted;
    expect(response.ok()).toBe(true);
    expect((await response.json()).errors).toBeUndefined();
  }

  private waitForMutation(operationName: string): Promise<Response> {
    return this.page.waitForResponse(
      (response) =>
        isDataHubGraphqlUrl(new URL(response.url())) &&
        response.request().postDataJSON()?.operationName === operationName,
      { timeout: TIMEOUTS.MEDIUM },
    );
  }

  async navigateToAnnouncements(): Promise<void> {
    await this.page.goto('/');
    await this.skipOnboarding();
    await this.skipIntroducePage();
    await this.page.keyboard.press('Escape');
    await this.v2HomePageAnnouncementsTab.click();
  }

  // Pinned links show in the Pinned Links section of the Discover tab, the home page's default tab.
  async navigateToPinnedLinks(): Promise<void> {
    await this.page.goto('/');
    await this.skipOnboarding();
    await this.skipIntroducePage();
    await this.page.keyboard.press('Escape');
  }

  async expectPostInSettings(title: string): Promise<void> {
    await this.retryAfterNavigating(
      () => this.navigate(),
      () => expect(this.getPostRow(title)).toBeVisible({ timeout: TIMEOUTS.SHORT }),
    );
  }

  async expectAnnouncementOnHome(title: string): Promise<void> {
    await this.retryAfterNavigating(
      () => this.navigateToAnnouncements(),
      () => expect(this.page.getByText(new RegExp(title, 'i'))).toBeVisible({ timeout: TIMEOUTS.SHORT }),
    );
  }

  async expectPinnedLinkOnHome(title: string): Promise<void> {
    await this.retryAfterNavigating(
      () => this.navigateToPinnedLinks(),
      () => expect(this.page.getByText(new RegExp(title, 'i'))).toBeVisible({ timeout: TIMEOUTS.SHORT }),
    );
  }

  /** Each navigation loads the post list again, picking up whatever the index now has. */
  private async retryAfterNavigating(open: () => Promise<void>, assertion: () => Promise<void>): Promise<void> {
    await expect(async () => {
      await open();
      await assertion();
    }).toPass({ timeout: DEFAULT_TIMEOUT, intervals: INDEX_POLL_INTERVALS });
  }

  async verifyPostRemovedFromHome(title: string): Promise<void> {
    await this.page.goto('/');
    await this.skipOnboarding();
    await this.skipIntroducePage();
    await this.page.keyboard.press('Escape');
    await this.v2HomePageAnnouncementsTab.click();
    await this.page.waitForLoadState('networkidle');
    await expect(this.page.getByText(title)).toBeHidden();
  }

  async verifyPinnedLinkRemovedFromHome(title: string): Promise<void> {
    await this.navigateToPinnedLinks();
    await this.page.waitForLoadState('networkidle');
    await expect(this.page.getByText(title)).toBeHidden();
  }
}
