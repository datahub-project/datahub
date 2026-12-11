import path from 'node:path';
import { test, expect } from '../../fixtures/base-test';
import { MFEFrameworkPage } from '../../pages/mfe-framework.page';
import { TIMEOUTS } from '../../utils/constants';
import { DomainTag, TestTag } from '../../utils/test-tags';

const MFE_CONFIG_YAML = `subNavigationMode: false
microFrontends:
  - id: HelloWorld
    label: HelloWorld Cypress
    path: /helloworld-mfe
    remoteEntry: http://localhost:3002/remoteEntry.js
    module: helloWorldMFE/mount
    flags:
      enabled: true
      showInNav: true
    navIcon: HandWaving`;

const REMOTE_ENTRY_SUCCESS = `
window.helloWorldMFE = {
  init: function(shared) {
    console.log('helloWorldMFE.init() called');
  },
  get: function(module) {
    console.log('helloWorldMFE.get() called for:', module);
    return Promise.resolve(() => {
      return function mount(containerElement, props) {
        if (containerElement) {
          const heading = document.createElement('h1');
          heading.textContent = 'HelloWorld Cypress MFE Mounted';
          heading.dataset.contract = [props.contractVersion, props.slot, props.basePath].join(':');
          containerElement.appendChild(heading);
        }
        return () => console.log('cleanup called');
      };
    });
  }
};`;

const MFE_NAME = 'HelloWorld Cypress';
const MFE_PATH = '/helloworld-mfe';
const MFE_CONTENT = 'HelloWorld Cypress MFE Mounted';

test.describe('MFE Framework Configuration', () => {
  test.beforeEach(async ({ page }) => {
    const mfePage = new MFEFrameworkPage(page);
    await mfePage.setupMFEFramework(MFE_CONFIG_YAML);
  });

  test('shows all MFE items from YAML in the sidebar', { tag: [DomainTag.Catalog] }, async ({ page }) => {
    const mfePage = new MFEFrameworkPage(page);

    await mfePage.waitForSidebar();
    await mfePage.waitForPageLoad();
    await expect(mfePage.mfeItemByName(MFE_NAME)).toBeVisible({ timeout: TIMEOUTS.LONG });
  });

  test(
    'navigates to MFE route when sidebar item is clicked and shows error if mounting fails',
    { tag: [DomainTag.Catalog] },
    async ({ page }) => {
      const mfePage = new MFEFrameworkPage(page);

      await mfePage.mockRemoteEntry(503, 'Service Unavailable');
      await mfePage.waitForSidebar();
      await mfePage.clickMFEItem(MFE_NAME);
      await mfePage.waitForMFENavigation(MFE_PATH);
      await expect(mfePage.errorMessage(MFE_NAME)).toBeVisible({ timeout: TIMEOUTS.LONG });
    },
  );

  test(
    'navigates to MFE route when sidebar item is clicked and shows MFE container on success',
    { tag: [DomainTag.Catalog] },
    async ({ page }) => {
      const mfePage = new MFEFrameworkPage(page);

      await mfePage.mockRemoteEntry(200, REMOTE_ENTRY_SUCCESS);
      await mfePage.waitForSidebar();
      await mfePage.clickMFEItem(MFE_NAME);
      await mfePage.waitForMFENavigation(MFE_PATH);
      await expect(mfePage.mfeContainer()).toBeVisible({ timeout: TIMEOUTS.LONG });
      await expect(mfePage.mfeContainer().getByText(MFE_CONTENT)).toBeVisible({ timeout: TIMEOUTS.MEDIUM });
    },
  );
});

test('passes the app mount contract to a legacy remote', { tag: [DomainTag.Catalog, TestTag.P0] }, async ({ page }) => {
  const mfePage = new MFEFrameworkPage(page);
  await mfePage.mockFetchForMFEConfig(MFE_CONFIG_YAML);
  await mfePage.mockRemoteEntry(200, REMOTE_ENTRY_SUCCESS);
  await page.goto(`/mfe${MFE_PATH}`);
  await expect(page.getByRole('heading', { name: MFE_CONTENT })).toHaveAttribute(
    'data-contract',
    `1:nav.page:/mfe${MFE_PATH}`,
    {
      timeout: TIMEOUTS.LONG,
    },
  );
});

// Serve the two production chunks emitted by Vite and OriginJS for a named-only mount.
test(
  'loads a built named ESM mount from the same entry on a trailing-slash route',
  { tag: [DomainTag.Catalog, TestTag.P0] },
  async ({ page }) => {
    const mfePage = new MFEFrameworkPage(page);
    await mfePage.mockFetchForMFEConfig(
      MFE_CONFIG_YAML.replace(
        'remoteEntry: http://localhost:3002/remoteEntry.js',
        'format: esm\n    from: vite\n    remoteEntry: assets/remoteEntry.js',
      ),
    );
    for (const chunk of ['remoteEntry.js', '__federation_expose_Mount-CtTVcBCc.js']) {
      await page.route(
        (url) => url.pathname === `/assets/${chunk}`,
        (route) =>
          route.fulfill({
            contentType: 'application/javascript',
            path: path.join(__dirname, 'fixtures', `${chunk}.txt`),
          }),
      );
    }
    await page.goto(`/mfe${MFE_PATH}/`);
    await expect(page.getByText(`nav.page:app:/mfe${MFE_PATH}`, { exact: true })).toBeVisible({
      timeout: TIMEOUTS.LONG,
    });
  },
);

for (const parentFirst of [true, false]) {
  test(
    `fills the Settings pane and selects the nested extension (parentFirst=${parentFirst})`,
    { tag: [DomainTag.Catalog, TestTag.P0] },
    async ({ page }) => {
      const mfePage = new MFEFrameworkPage(page);
      const extensions = [
        { id: 'parent', label: 'Custom settings', path: '/settings/custom' },
        { id: 'child', label: 'Custom details', path: '/settings/custom/details' },
      ];
      await mfePage.mockFetchForMFEConfig(
        JSON.stringify({
          microFrontends: (parentFirst ? extensions : extensions.reverse()).map((entry) => ({
            ...entry,
            slot: 'settings',
            remoteEntry: 'http://localhost:3002/remoteEntry.js',
            module: 'helloWorldMFE/mount',
            flags: { enabled: true, showInNav: true },
            navIcon: 'Gear',
          })),
        }),
      );
      await mfePage.mockRemoteEntry(200, REMOTE_ENTRY_SUCCESS);
      await page.goto('/settings/custom/details/runs');
      await expect(page.getByRole('heading', { name: MFE_CONTENT })).toHaveAttribute(
        'data-contract',
        '1:nav.page:/settings/custom/details',
      );
      await expect(page.getByRole('menuitem', { name: 'Custom details', exact: true })).toHaveAttribute(
        'aria-current',
        'page',
      );
      await expect(page.getByRole('menuitem', { name: 'Custom settings', exact: true })).not.toHaveAttribute(
        'aria-current',
        'page',
      );
      const remainingWidth = await mfePage
        .mfeContainer()
        .evaluate((root) => root.parentElement!.clientWidth - root.getBoundingClientRect().width);
      expect(Math.abs(remainingWidth)).toBeLessThanOrEqual(1);
      await page.goto('/settings/preferences');
      await expect(page.getByRole('menuitem', { name: 'Appearance', exact: true })).toHaveAttribute(
        'aria-current',
        'page',
      );
    },
  );
}
