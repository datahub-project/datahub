import { render, screen } from '@testing-library/react';
import React from 'react';
import { MemoryRouter, Route } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { SettingsPage } from '@app/settingsV2/SettingsPage';
import { PATHS } from '@app/settingsV2/settingsPaths';
import type { SettingsPath } from '@app/settingsV2/types';
import CustomThemeProvider from '@src/CustomThemeProvider';
import { DEFAULT_APP_CONFIG } from '@src/appConfigContext';

const ALL_PRIVILEGES = new Proxy({}, { get: () => true });

const mocks = vi.hoisted(() => ({
    userLoaded: true,
    configLoaded: true,
    viewsEnabled: true,
    privileges: {} as Record<string, boolean>,
    flags: {} as Record<string, boolean>,
    canManageMcpServers: false,
    mfeLoaded: false,
}));

// The real settings routes, each rendering a stub page, plus a page added without a sidebar entry.
vi.mock('@app/settingsV2/settingsPaths', async (importOriginal) => {
    const actual = await importOriginal<{ PATHS: SettingsPath[] }>();
    const paths = [...actual.PATHS.map((p) => p.path), 'no-entry'].map((path) => ({
        path,
        content: <div data-testid={`${path}-page`} />,
    }));
    return { PATHS: paths, DEFAULT_PATH: paths[0] };
});
// The sidebar reads these, so they decide which entries are hidden.
vi.mock('@app/context/useUserContext', () => ({
    useUserContext: () => ({ loaded: mocks.userLoaded, platformPrivileges: mocks.privileges }),
}));
vi.mock('@app/useAppConfig', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useAppConfig: () => ({
        config: {
            ...DEFAULT_APP_CONFIG,
            viewsConfig: { ...DEFAULT_APP_CONFIG.viewsConfig, enabled: mocks.viewsEnabled },
            policiesConfig: { ...DEFAULT_APP_CONFIG.policiesConfig, enabled: true },
            identityManagementConfig: { ...DEFAULT_APP_CONFIG.identityManagementConfig, enabled: true },
            featureFlags: { ...DEFAULT_APP_CONFIG.featureFlags, ...mocks.flags },
        },
        loaded: mocks.configLoaded,
    }),
}));
vi.mock('@app/settingsV2/platform/ai/mcpServers/hooks/useCanManageMcpServers', () => ({
    useCanManageMcpServers: () => mocks.canManageMcpServers,
}));
vi.mock('@app/mfeframework/mfeConfigLoader', () => ({
    useMFEConfigFromBackend: () => (mocks.mfeLoaded ? { microFrontends: [] } : null),
    getPlacementRoutes: () => [],
}));
// Once its config loads, a micro frontend adds an entry at the top of the sidebar.
vi.mock('@app/mfeframework/mfeNavBarMenuUtils', () => ({
    getMfeMenuItems: () => [{ type: 'ITEM', title: 'Extension', key: 'extension', link: '/settings/extension' }],
}));
vi.mock('@app/homeV2/layout/navBarRedesign/NavBarMenu', () => ({ default: () => null }));
vi.mock('@app/auth/useGetLogoutHandler', () => ({ default: () => () => undefined }));

const BUILT_IN_PATHS = PATHS.map((p) => p.path).filter((path) => path !== 'no-entry');

function renderAt(path: string) {
    let currentPath = '';
    const page = () => (
        <CustomThemeProvider>
            <MemoryRouter initialEntries={[path]}>
                <Route path="/settings" component={SettingsPage} />
                <Route
                    path="*"
                    render={({ location }) => {
                        currentPath = location.pathname;
                        return null;
                    }}
                />
            </MemoryRouter>
        </CustomThemeProvider>
    );
    const { rerender } = render(page());
    return { currentPath: () => currentPath, rerender: () => rerender(page()) };
}

describe('SettingsPage', () => {
    beforeEach(() => {
        Object.assign(mocks, {
            userLoaded: true,
            configLoaded: true,
            viewsEnabled: true,
            privileges: {},
            flags: {},
            canManageMcpServers: false,
            mfeLoaded: false,
        });
    });

    it('opens a page the sidebar shows', async () => {
        mocks.privileges = { manageIdentities: true };
        const { currentPath } = renderAt('/settings/identities');

        expect(await screen.findByTestId('identities-page')).toBeInTheDocument();
        expect(currentPath()).toBe('/settings/identities');
    });

    it('sends a direct link to a page the sidebar hides to the first page it shows', async () => {
        const { currentPath } = renderAt('/settings/identities');

        expect(await screen.findByTestId('views-page')).toBeInTheDocument();
        expect(screen.queryByTestId('identities-page')).not.toBeInTheDocument();
        expect(currentPath()).toBe('/settings/views');
    });

    it('sends a hidden page to the first visible page when that is not the default', async () => {
        Object.assign(mocks, { viewsEnabled: false, privileges: { manageIdentities: true } });
        const { currentPath } = renderAt('/settings/views');

        expect(await screen.findByTestId('identities-page')).toBeInTheDocument();
        expect(currentPath()).toBe('/settings/identities');
    });

    it('keeps a page with no sidebar entry closed', async () => {
        const { currentPath } = renderAt('/settings/no-entry');

        expect(await screen.findByTestId('views-page')).toBeInTheDocument();
        expect(screen.queryByTestId('no-entry-page')).not.toBeInTheDocument();
        expect(currentPath()).toBe('/settings/views');
    });

    // A route without a matching sidebar entry stays closed to everyone, so a new page must add one.
    it.each(BUILT_IN_PATHS)('opens %s for an admin with every feature on', async (path) => {
        Object.assign(mocks, {
            privileges: ALL_PRIVILEGES,
            flags: { customFabricTypesEnabled: true, readOnlyModeEnabled: false },
            canManageMcpServers: true,
        });
        const { currentPath } = renderAt(`/settings/${path}`);

        expect(await screen.findByTestId(`${path}-page`)).toBeInTheDocument();
        expect(currentPath()).toBe(`/settings/${path}`);
    });

    it.each(['/settings', '/settings/'])('sends %s to the first page the sidebar shows', async (path) => {
        Object.assign(mocks, { viewsEnabled: false, privileges: { manageIdentities: true } });
        const { currentPath } = renderAt(path);

        expect(await screen.findByTestId('identities-page')).toBeInTheDocument();
        expect(currentPath()).toBe('/settings/identities');
    });

    it('lands on a built-in page when a micro frontend leads the sidebar', async () => {
        mocks.mfeLoaded = true;
        const { currentPath } = renderAt('/settings/identities');

        expect(await screen.findByTestId('views-page')).toBeInTheDocument();
        expect(currentPath()).toBe('/settings/views');
    });

    it.each([
        ['the user', { userLoaded: false }],
        ['the app config', { configLoaded: false }],
    ])('waits for %s to load before redirecting', (_, loading) => {
        Object.assign(mocks, loading);
        const { currentPath } = renderAt('/settings/identities');

        expect(currentPath()).toBe('/settings/identities');
        expect(screen.queryByTestId('identities-page')).not.toBeInTheDocument();
    });

    it("opens an admin's direct link once the user and app config load", async () => {
        // While loading, the sidebar hides every page that needs a privilege.
        Object.assign(mocks, { userLoaded: false, configLoaded: false });
        const { currentPath, rerender } = renderAt('/settings/identities');
        expect(currentPath()).toBe('/settings/identities');

        Object.assign(mocks, { userLoaded: true, configLoaded: true, privileges: { manageIdentities: true } });
        rerender();

        expect(await screen.findByTestId('identities-page')).toBeInTheDocument();
        expect(currentPath()).toBe('/settings/identities');
    });
});
