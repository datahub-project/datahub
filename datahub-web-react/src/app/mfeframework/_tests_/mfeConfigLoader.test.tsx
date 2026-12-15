import { render, waitFor } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import themes from '@conf/theme/themes';
import { renderHook } from '@utils/test-utils/renderHook';

/**
 * Test Isolation and Mocking Strategy
 * -----------------------------------
 * Each test in this file sets up its own mocks for YAML parsing and file imports
 * using inline helper functions. This ensures:
 *   - Complete isolation between tests: no mock leakage or shared state.
 *   - Deterministic behavior: each test controls exactly what the YAML parser and file return.
 *   - No external file reads: all YAML content is mocked, never loaded from disk.
 *   - Flexible mocking: UI dependencies and config variations are easily handled per test.
 * This approach keeps tests robust, maintainable, and focused on the intended scenario.
 */

function mockYamlLoad(returnValue: any) {
    vi.doMock('js-yaml', () => ({
        default: { load: vi.fn().mockReturnValue(returnValue) },
    }));
}

function mockYamlLoadThrows(error: Error) {
    vi.doMock('js-yaml', () => ({
        default: {
            load: vi.fn().mockImplementation(() => {
                throw error;
            }),
        },
    }));
}

function mockReactRouter() {
    vi.doMock('react-router', () => ({
        Route: ({ path, render: renderProp, component: Component, ...rest }: any) => {
            let content: React.ReactNode = null;
            if (renderProp) {
                content = renderProp(rest);
            } else if (Component) {
                content = React.createElement(Component, rest);
            }
            return (
                <div>
                    Route: {path} - {content}
                </div>
            );
        },
        Switch: ({ children }: any) => <div>Switch: {children}</div>,
        useHistory: () => ({
            replace: vi.fn(),
            push: vi.fn(),
            goBack: vi.fn(),
            location: {},
        }),
    }));
}

function mockMFEBasePage() {
    vi.doMock('@app/mfeframework/MFEConfigurableContainer', () => ({
        // The loader imports this constant too, so the mock must provide it.
        DEFAULT_LOAD_TIMEOUT_MS: 10000,
        MFEBaseConfigurablePage: ({ config }: { config: any }) => <div>MFE: {config.module}</div>,
    }));
}

const validParsedYaml = {
    subNavigationMode: false,
    microFrontends: [
        {
            id: 'example-1',
            label: 'Example MFE Yaml Item',
            path: '/example-mfe-item',
            remoteEntry: 'http://example.com/remoteEntry.js',
            module: 'exampleApplication/mount',
            flags: { enabled: true, showInNav: true },
            navIcon: 'Gear',
        },
        {
            id: 'myapp',
            label: 'myapp from Yaml',
            path: '/myapp-mfe',
            remoteEntry: 'http://localhost:9111/remoteEntry.js',
            module: 'myapp/mount',
            flags: { enabled: true, showInNav: false },
            navIcon: 'Globe',
        },
    ],
};

describe('mfeConfigLoader', () => {
    beforeEach(() => {
        vi.resetModules();
    });

    // Helper to mock fetch for YAML string
    function mockFetchYaml(yamlString: string) {
        global.fetch = vi.fn(() =>
            Promise.resolve(
                new Response(yamlString, {
                    status: 200,
                    headers: { 'Content-Type': 'text/plain' },
                }),
            ),
        ) as typeof global.fetch;
    }

    it('shares the loaded registry after the last consumer unmounts', async () => {
        mockFetchYaml('registry');
        mockYamlLoad(validParsedYaml);
        const { useMFEConfigFromBackend } = await import('../mfeConfigLoader');
        const first = renderHook(() => useMFEConfigFromBackend());
        await waitFor(() => expect(first.result.current).toBeTruthy());
        const initial = first.result.current;
        first.unmount();
        const second = renderHook(() => useMFEConfigFromBackend());
        await waitFor(() => expect(second.result.current).toBe(initial));
        expect(global.fetch).toHaveBeenCalledTimes(1);
    });

    it('retries a failed registry request on a later mount', async () => {
        const error = vi.spyOn(console, 'error').mockImplementation(() => {});
        try {
            mockFetchYaml('registry');
            vi.mocked(global.fetch).mockRejectedValueOnce(new Error('unavailable'));
            mockYamlLoad(validParsedYaml);
            const { useMFEConfigFromBackend } = await import('../mfeConfigLoader');
            const first = renderHook(() => useMFEConfigFromBackend());
            await waitFor(() => expect(error).toHaveBeenCalledWith('[MFE Loader] Config error:', expect.any(Error)));
            first.unmount();
            const next = renderHook(() => useMFEConfigFromBackend());
            await waitFor(() => expect(next.result.current).toBeTruthy());
            expect(global.fetch).toHaveBeenCalledTimes(2);
        } finally {
            error.mockRestore();
        }
    });

    it('loadMFEConfigFromYAML parses valid YAML and validates config', async () => {
        mockYamlLoad(validParsedYaml);
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        const result = loadMFEConfigFromYAML('irrelevant');
        expect(result.subNavigationMode).toBe(false);
        expect(result.microFrontends.length).toBe(2);
        expect(result.microFrontends[0]).toMatchObject(validParsedYaml.microFrontends[0]);
        expect(result.microFrontends[1]).toMatchObject(validParsedYaml.microFrontends[1]);
    });

    it('resolves same-origin ESM entries and keeps the first matching route', async () => {
        const spy = vi.spyOn(console, 'error').mockImplementation(() => {});
        try {
            const entry = {
                ...validParsedYaml.microFrontends[0],
                format: 'esm',
                from: 'vite',
                remoteEntry: '/remote.js',
            };
            mockYamlLoad({ microFrontends: [entry, { ...entry, path: entry.path.toUpperCase() }] });
            const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
            expect(loadMFEConfigFromYAML('').microFrontends).toEqual([
                { ...entry, remoteEntry: new URL('/remote.js', window.location.href).href },
            ]);
            expect(spy).toHaveBeenCalledWith('[MFE Loader] Duplicate route:', entry.path.toUpperCase());
        } finally {
            spy.mockRestore();
        }
    });

    it('loads an external ESM URL only from the configured HTTPS origin and port', async () => {
        const origin = 'https://ui.example.org:8443';
        const urls = [
            `${origin}/remote.js`,
            'https://ui.example.org/remote.js',
            'https://ui.example.org.evil.test:8443/remote.js',
            'http://ui.example.org:8443/remote.js',
            '//ui.example.org:8443/remote.js',
            'https://user@ui.example.org:8443/remote.js',
        ];
        mockYamlLoad({
            trustedEsmOrigins: [origin],
            microFrontends: urls.map((remoteEntry, i) => ({
                ...validParsedYaml.microFrontends[0],
                path: `/app-${i}`,
                format: 'esm',
                remoteEntry,
            })),
        });
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        expect(loadMFEConfigFromYAML('').microFrontends.map((entry) => entry.remoteEntry)).toEqual([urls[0]]);
    });

    it.each(
        [
            'https://ui.example.org',
            ['https://ui.example.org', 'https://*.example.org'],
            ['http://ui.example.org'],
            ['https://ui.example.org/path'],
            ['https://ui.example.org?'],
            ['https://ui.example.org#fragment'],
            ['https://user@ui.example.org'],
            [null],
        ].map((value) => ({ value })),
    )('keeps local ESM and legacy webpack entries with malformed trust configuration %#', async ({ value }) => {
        const base = validParsedYaml.microFrontends[0];
        mockYamlLoad({
            trustedEsmOrigins: value,
            microFrontends: [
                { ...base, path: '/local', format: 'esm', remoteEntry: '/entry.js' },
                { ...base, path: '/external', format: 'esm', remoteEntry: 'https://ui.example.org/entry.js' },
                { ...base, path: '/legacy', remoteEntry: 'https://old.example.org/entry.js' },
            ],
        });
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        expect(loadMFEConfigFromYAML('').microFrontends.map((entry) => entry.path)).toEqual(['/local', '/legacy']);
    });

    it.each([{ from: 'vite' }, { from: 'vite', format: 'var' }])(
        'rejects Vite configuration without ESM format %#',
        async (extra) => {
            const spy = vi.spyOn(console, 'error').mockImplementation(() => {});
            try {
                mockYamlLoad({ microFrontends: [{ ...validParsedYaml.microFrontends[0], ...extra }] });
                const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
                expect(loadMFEConfigFromYAML('').microFrontends).toEqual([]);
                expect(spy).toHaveBeenCalledWith(
                    expect.any(String),
                    expect.arrayContaining(['Vite remotes require ESM format']),
                );
            } finally {
                spy.mockRestore();
            }
        },
    );

    it('accepts same-origin HTTP on an HTTP deployment and requires HTTPS for external entries', async () => {
        const { resolveEsmRemoteEntry } = await import('../esmRemoteEntry');
        const base = new URL('http://metadata.example.org');
        expect(resolveEsmRemoteEntry('/remote.js', base, new Set())).toBe('http://metadata.example.org/remote.js');
        expect(() => resolveEsmRemoteEntry('http://elsewhere.example.org/remote.js', base, new Set())).toThrow();
    });

    it('deduplicates Settings routes without suppressing app routes with the same configured path', async () => {
        const spy = vi.spyOn(console, 'error').mockImplementation(() => {});
        try {
            const entry = validParsedYaml.microFrontends[0];
            const placement = { area: 'settings', path: '/settings/example', navIcon: 'Gear', showInNav: true };
            mockYamlLoad({
                microFrontends: [
                    { ...entry, placement },
                    { ...entry, placement: { ...placement, path: '/settings/example/' } },
                    { ...entry, placement: { ...placement, path: '/other' } },
                    { ...entry, placement: { ...placement, path: '/settings/tokens/extra' } },
                    { ...entry, path: '/settings/example' },
                ],
            });
            const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
            expect(loadMFEConfigFromYAML('').microFrontends.map(({ slot, path }) => [slot, path])).toEqual([
                ['settings', '/settings/example'],
                [undefined, '/settings/example'],
            ]);
            expect(spy).toHaveBeenCalledWith(
                expect.any(String),
                expect.arrayContaining(['Settings placement requires a path under /settings/']),
            );
            expect(spy).toHaveBeenCalledWith(
                expect.any(String),
                expect.arrayContaining(['Settings placement overlaps a built-in route']),
            );
            expect(spy).toHaveBeenCalledWith('[MFE Loader] Duplicate route:', '/settings/example/');
        } finally {
            spy.mockRestore();
        }
    });

    it('normalizes page placement and rejects unsupported slots', async () => {
        const spy = vi.spyOn(console, 'error').mockImplementation(() => {});
        try {
            const common = {
                id: 'example',
                label: 'Example',
                remoteEntry: '/entry.js',
                module: 'example/mount',
                flags: { enabled: true },
            };
            mockYamlLoad({
                microFrontends: [
                    {
                        ...common,
                        placement: {
                            path: '/one',
                            navIcon: 'Gear',
                            showInNav: true,
                            tabName: 'Ignored',
                            entityTypes: ['dataset'],
                        },
                    },
                    { ...common, placement: { slot: 'unsupported', path: '/two', navIcon: 'Gear', showInNav: true } },
                ],
            });
            const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
            const parsed = loadMFEConfigFromYAML('');
            expect(parsed.microFrontends).toEqual([
                expect.objectContaining({
                    path: '/one',
                    slot: 'app',
                    navIcon: 'Gear',
                    flags: { enabled: true, showInNav: true },
                }),
            ]);
            expect(spy).toHaveBeenCalledWith(expect.any(String), expect.arrayContaining(['Invalid page placement']));
        } finally {
            spy.mockRestore();
        }
    });

    it.each([
        // eslint-disable-next-line no-script-url
        'javascript:alert(1)',
        '//example.org/remote.js',
        'data:text/javascript,42',
        `blob:${window.location.origin}/remote`,
        '',
        'https://[',
    ])('rejects ESM entry %s', async (remoteEntry) => {
        const spy = vi.spyOn(console, 'error').mockImplementation(() => {});
        try {
            mockYamlLoad({
                microFrontends: [{ ...validParsedYaml.microFrontends[0], format: 'esm', from: 'vite', remoteEntry }],
            });
            const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
            expect(loadMFEConfigFromYAML('').microFrontends).toEqual([]);
            expect(spy).toHaveBeenCalledWith(expect.any(String), expect.arrayContaining(['Invalid ESM entry URL']));
        } finally {
            spy.mockRestore();
        }
    });

    it('loadMFEConfigFromYAML filters out entries with missing required fields', async () => {
        const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
        mockYamlLoad({
            subNavigationMode: false,
            microFrontends: [
                {
                    // id missing, navIcon missing
                    label: 'Missing ID and navIcon',
                    path: '/missing-id',
                    remoteEntry: 'remoteEntry.js',
                    module: 'MissingIdModule/mount',
                    flags: { enabled: true, showInNav: false },
                },
            ],
        });
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        const result = loadMFEConfigFromYAML('irrelevant');
        // Invalid entries should be filtered out
        expect(result.microFrontends.length).toBe(0);
        // Errors should be logged
        expect(consoleErrorSpy).toHaveBeenCalledWith(
            expect.stringContaining('[MFE Loader] Invalid config for entry'),
            expect.arrayContaining([
                expect.stringContaining('Missing required field: id'),
                expect.stringContaining('Missing required field: navIcon'),
            ]),
        );
        consoleErrorSpy.mockRestore();
    });

    it('loadMFEConfigFromYAML filters out entries with invalid module pattern', async () => {
        const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
        mockYamlLoad({
            subNavigationMode: false,
            microFrontends: [
                {
                    id: 'myId',
                    label: 'myLabel',
                    path: '/my-path',
                    remoteEntry: 'remoteEntry.js',
                    module: 'invalidmodule', // missing '/' separator
                    flags: { enabled: true, showInNav: false },
                    navIcon: 'Gear',
                },
            ],
        });
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        const result = loadMFEConfigFromYAML('irrelevant');
        // Invalid entry should be filtered out
        expect(result.microFrontends.length).toBe(0);
        // Error should be logged for invalid module pattern
        expect(consoleErrorSpy).toHaveBeenCalledWith(
            expect.stringContaining('[MFE Loader] Invalid config for entry'),
            expect.arrayContaining([
                expect.stringContaining('module must be a string with pattern "moduleName/functionName"'),
            ]),
        );
        consoleErrorSpy.mockRestore();
    });

    it('loadMFEConfigFromYAML filters out entries with multiple validation errors', async () => {
        const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
        mockYamlLoad({
            subNavigationMode: false,
            microFrontends: [
                {
                    id: 'bad-flags',
                    label: 'Bad Flags',
                    path: '/bad-flags',
                    remoteEntry: 'remoteEntry.js',
                    module: 123, // not a string
                    flags: { enabled: 'yes', showInNav: false }, // enabled not boolean
                    navIcon: 123, // not a string
                },
            ],
        });
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        const result = loadMFEConfigFromYAML('irrelevant');
        // Invalid entries should be filtered out
        expect(result.microFrontends.length).toBe(0);
        // All errors should be logged
        expect(consoleErrorSpy).toHaveBeenCalledWith(
            expect.stringContaining('[MFE Loader] Invalid config for entry'),
            expect.arrayContaining([
                expect.stringContaining('module must be a string'),
                expect.stringContaining('flags.enabled must be boolean'),
                expect.stringContaining('navIcon must be a non-empty string'),
            ]),
        );
        consoleErrorSpy.mockRestore();
    });

    it('loadMFEConfigFromYAML keeps a valid top-level loadTimeoutMs', async () => {
        mockYamlLoad({ ...validParsedYaml, loadTimeoutMs: 8000 });
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        const result = loadMFEConfigFromYAML('irrelevant');
        expect(result.loadTimeoutMs).toBe(8000);
    });

    it('loadMFEConfigFromYAML ignores an invalid loadTimeoutMs without dropping the MFE', async () => {
        const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
        mockYamlLoad({ ...validParsedYaml, loadTimeoutMs: 'soon' });
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        const result = loadMFEConfigFromYAML('irrelevant');
        // The MFEs survive so a bad timeout can never take them offline; the timeout falls back.
        expect(result.microFrontends).toHaveLength(validParsedYaml.microFrontends.length);
        expect(result.loadTimeoutMs).toBeUndefined();
        expect(consoleErrorSpy).toHaveBeenCalledWith(
            expect.stringContaining('Ignoring invalid loadTimeoutMs'),
            expect.anything(),
        );
        consoleErrorSpy.mockRestore();
    });

    it('loadMFEConfigFromYAML ignores a loadTimeoutMs above the browser timer limit', async () => {
        // setTimeout treats delays above 2^31-1 ms as ~1 ms, which would fail the MFE immediately.
        const consoleErrorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
        mockYamlLoad({ ...validParsedYaml, loadTimeoutMs: 2_147_483_648 });
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        expect(loadMFEConfigFromYAML('irrelevant').loadTimeoutMs).toBeUndefined();
        consoleErrorSpy.mockRestore();
    });

    it('loadMFEConfigFromYAML accepts a loadTimeoutMs exactly at the browser timer limit', async () => {
        mockYamlLoad({ ...validParsedYaml, loadTimeoutMs: 2_147_483_647 });
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        expect(loadMFEConfigFromYAML('irrelevant').loadTimeoutMs).toBe(2_147_483_647);
    });

    it('loadMFEConfigFromYAML throws if microFrontends is missing', async () => {
        mockYamlLoad({});
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        expect(() => loadMFEConfigFromYAML('irrelevant')).toThrow(
            '[MFE Loader] Invalid YAML: missing microFrontends array',
        );
    });

    it('loadMFEConfigFromYAML throws if YAML parsing fails', async () => {
        mockYamlLoadThrows(new Error('bad yaml'));
        const { loadMFEConfigFromYAML } = await import('../mfeConfigLoader');
        expect(() => loadMFEConfigFromYAML('irrelevant')).toThrow('bad yaml');
    });

    it('useMFEConfigFromBackend returns config if YAML is valid', async () => {
        const yamlString = `
            subNavigationMode: false
            microFrontends:
              - id: example-1
                label: Example MFE Yaml Item
                path: /example-mfe-item
                remoteEntry: http://example.com/remoteEntry.js
                module: exampleApplication/mount
                flags:
                  enabled: true
                  showInNav: true
                navIcon: Gear
            `;

        mockFetchYaml(yamlString);
        mockYamlLoad({
            subNavigationMode: false,
            microFrontends: [
                {
                    id: 'example-1',
                    label: 'Example MFE Yaml Item',
                    path: '/example-mfe-item',
                    remoteEntry: 'http://example.com/remoteEntry.js',
                    module: 'exampleApplication/mount',
                    flags: { enabled: true, showInNav: true },
                    navIcon: 'Gear',
                },
            ],
        });
        const { useMFEConfigFromBackend } = await import('../mfeConfigLoader');
        const { result } = renderHook(() => useMFEConfigFromBackend());
        await waitFor(() => {
            expect(result.current?.microFrontends[0]).toMatchObject({
                id: 'example-1',
                label: 'Example MFE Yaml Item',
                path: '/example-mfe-item',
                remoteEntry: 'http://example.com/remoteEntry.js',
                module: 'exampleApplication/mount',
                flags: { enabled: true, showInNav: true },
                navIcon: 'Gear',
            });
        });
    });

    it('useMFEConfigFromBackend returns null if Yaml is empty', async () => {
        mockYamlLoad(null);
        const { useMFEConfigFromBackend } = await import('../mfeConfigLoader');
        const { result } = renderHook(() => useMFEConfigFromBackend());
        expect(result.current).toBeNull();
    });

    it('useMFEConfigFromBackend returns null if YAML is invalid', async () => {
        mockYamlLoadThrows(new Error('bad yaml'));
        const { useMFEConfigFromBackend } = await import('../mfeConfigLoader');
        const { result } = renderHook(() => useMFEConfigFromBackend());
        expect(result.current).toBeNull();
    });

    it('useDynamicRoutes returns empty array if no config', async () => {
        mockYamlLoad(null);
        const { useDynamicRoutes } = await import('../mfeConfigLoader');
        const { result } = renderHook(() => useDynamicRoutes());
        expect(result.current).toEqual([]);
    });

    it('useDynamicRoutes returns Route elements for each MFE', async () => {
        const yamlString = `
        subNavigationMode: false
        microFrontends:
          - id: example-1
            label: Example MFE Yaml Item
            path: /example-mfe-item
            remoteEntry: http://example.com/remoteEntry.js
            module: exampleApplication/mount
            flags:
              enabled: true
              showInNav: true
            navIcon: Gear
          - id: myapp
            label: myapp from Yaml
            path: /myapp-mfe
            remoteEntry: http://localhost:9111/remoteEntry.js
            module: myapp/mount
            flags:
              enabled: true
              showInNav: false
            navIcon: Globe
        `;
        mockFetchYaml(yamlString);
        mockYamlLoad(validParsedYaml);
        const { useDynamicRoutes } = await import('../mfeConfigLoader');
        const { result } = renderHook(() => useDynamicRoutes());
        await waitFor(() => {
            expect(result.current).toHaveLength(2);
        });
        expect(result.current[0].props.path).toBe('/mfe/example-mfe-item');
        expect(result.current[1].props.path).toBe('/mfe/myapp-mfe');
    });

    it('useDynamicRoutes applies the yaml loadTimeoutMs to every MFE', async () => {
        mockFetchYaml('irrelevant');
        mockYamlLoad({ ...validParsedYaml, loadTimeoutMs: 8000 });
        const { useDynamicRoutes } = await import('../mfeConfigLoader');
        const { result } = renderHook(() => useDynamicRoutes());
        await waitFor(() => {
            expect(result.current).toHaveLength(2);
        });
        expect(result.current[0].props.render().props.loadTimeoutMs).toBe(8000);
        expect(result.current[1].props.render().props.loadTimeoutMs).toBe(8000);
    });

    it('useDynamicRoutes falls back to the 10000ms default when the yaml sets no timeout', async () => {
        mockFetchYaml('irrelevant');
        mockYamlLoad(validParsedYaml);
        const { useDynamicRoutes } = await import('../mfeConfigLoader');
        const { result } = renderHook(() => useDynamicRoutes());
        await waitFor(() => {
            expect(result.current).toHaveLength(2);
        });
        expect(result.current[0].props.render().props.loadTimeoutMs).toBe(10000);
    });

    it('MFERoutes renders the dynamic routes', async () => {
        const yamlString = `
        subNavigationMode: false
        microFrontends:
          - id: example-1
            label: Example MFE Yaml Item
            path: /example-mfe-item
            remoteEntry: http://example.com/remoteEntry.js
            module: exampleApplication/mount
            flags:
              enabled: true
              showInNav: true
            navIcon: Gear
          - id: myapp
            label: myapp from Yaml
            path: /myapp-mfe
            remoteEntry: http://localhost:9111/remoteEntry.js
            module: myapp/mount
            flags:
              enabled: true
              showInNav: false
            navIcon: Globe
        `;
        mockFetchYaml(yamlString);
        mockYamlLoad(validParsedYaml);
        mockReactRouter();
        mockMFEBasePage();
        const { MFERoutes } = await import('../mfeConfigLoader');
        // NoPageFound (the catch-all route) reads theme.colors via styled-components,
        // so MFERoutes must render inside a theme provider.
        const { container } = render(
            <ThemeProvider theme={themes.themeV2}>
                <MFERoutes />
            </ThemeProvider>,
        );
        await waitFor(() => {
            expect(container.textContent).toContain('Route: /mfe/example-mfe-item');
            expect(container.textContent).toContain('Route: /mfe/myapp-mfe');
            expect(container.textContent).toContain('MFE: exampleApplication/mount');
            expect(container.textContent).toContain('MFE: myapp/mount');
        });
    });
});
