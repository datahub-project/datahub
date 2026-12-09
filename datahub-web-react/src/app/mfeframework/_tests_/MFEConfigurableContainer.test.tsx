import { act, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { MemoryRouter, Route, useHistory } from 'react-router-dom';
import { ThemeProvider } from 'styled-components';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { MFEBaseConfigurablePage } from '@app/mfeframework/MFEConfigurableContainer';
import type { MountProps } from '@app/mfeframework/contract';
import * as navBarHooks from '@app/useShowNavBarRedesign';
import themeV2 from '@conf/theme/themeV2';
import { CustomThemeContext } from '@src/customThemeContext';

// Mock theme and navbar hooks
vi.spyOn(navBarHooks, 'useShowNavBarRedesign').mockReturnValue(true);

const validParsedYaml = {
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

const sampleTheme = {
    styles: {
        'border-radius-navbar-redesign': '16px',
        'box-shadow-navbar-redesign': 'none',
    },
    colors: {
        bg: 'none',
    },
    assets: {},
    content: {},
};

// Mock federation methods
const { setRemoteMock } = vi.hoisted(() => ({ setRemoteMock: vi.fn() }));
const { getRemoteMock } = vi.hoisted(() => ({ getRemoteMock: vi.fn() }));
const { unwrapModuleMock } = vi.hoisted(() => ({ unwrapModuleMock: vi.fn() }));

vi.mock('virtual:__federation__', () => ({
    __federation_method_getRemote: getRemoteMock,
    __federation_method_setRemote: setRemoteMock,
    __federation_method_unwrapDefault: unwrapModuleMock,
}));

// Capture tracked events; EventType resolves each member to its own name so events can be matched by string.
const { trackEventMock } = vi.hoisted(() => ({ trackEventMock: vi.fn() }));
vi.mock('@app/analytics', () => ({
    __esModule: true,
    default: { event: trackEventMock },
    EventType: new Proxy({}, { get: (_target, key) => String(key) }),
}));

describe('MFEBaseConfigurablePage', () => {
    // Restore real timers even when a fake-timer test fails, so they can't leak into later tests.
    afterEach(() => {
        vi.useRealTimers();
    });

    beforeEach(() => {
        vi.clearAllMocks();
        getRemoteMock.mockReset();
        unwrapModuleMock.mockReset();
    });

    const renderPage = (
        yaml: any,
        loadTimeoutMs?: number,
        onHistory?: (history: ReturnType<typeof useHistory>) => void,
    ) => {
        return render(
            <MemoryRouter initialEntries={[yaml.path]}>
                <Route
                    render={({ history }) => {
                        onHistory?.(history);
                        return null;
                    }}
                />
                <ThemeProvider theme={sampleTheme as any}>
                    <MFEBaseConfigurablePage config={yaml} loadTimeoutMs={loadTimeoutMs} />
                </ThemeProvider>
            </MemoryRouter>,
        );
    };

    it('delivers resolved theme changes until unsubscribe without remounting', async () => {
        const listener = vi.fn();
        let unsubscribe: () => void;
        const cleanup = vi.fn();
        const mount = vi.fn((_element: HTMLElement, props: MountProps) => {
            const first = props.subscribeTheme(listener);
            unsubscribe = props.subscribeTheme(listener);
            first();
            return () => {
                unsubscribe();
                cleanup();
            };
        });
        unwrapModuleMock.mockResolvedValue({ mount });
        const config = validParsedYaml.microFrontends[0];
        const page = (theme: typeof themeV2 & { brandSeed?: string }) => (
            <CustomThemeContext.Provider value={{ theme, updateTheme: vi.fn() }}>
                <ThemeProvider theme={theme}>
                    <MFEBaseConfigurablePage config={config} />
                </ThemeProvider>
            </CustomThemeContext.Provider>
        );
        const view = render(<MemoryRouter>{page(themeV2)}</MemoryRouter>);
        await waitFor(() => expect(mount).toHaveBeenCalledTimes(1));
        const props = mount.mock.calls[0][1];
        expect(props.theme).toEqual({
            id: themeV2.id,
            colors: themeV2.colors,
            styles: themeV2.styles,
            brandSeed: undefined,
        });
        expect(props).toMatchObject({ slot: 'nav.page', basePath: '/mfe/example-mfe-item' });
        view.rerender(<MemoryRouter>{page({ ...themeV2, brandSeed: '#888888' })}</MemoryRouter>);
        expect(listener).toHaveBeenCalledWith(expect.objectContaining({ brandSeed: '#888888' }));
        expect(mount).toHaveBeenCalledTimes(1);
        unsubscribe!();
        view.rerender(<MemoryRouter>{page({ ...themeV2, brandSeed: '#999999' })}</MemoryRouter>);
        expect(listener).toHaveBeenCalledTimes(1);
        view.unmount();
        expect(cleanup).toHaveBeenCalledTimes(1);
    });

    it('isolates a replacement from the previous remote’s listeners and cleanup', async () => {
        const oldListener = vi.fn();
        const newListener = vi.fn();
        const oldCleanup = vi.fn(() => {
            throw Error('Retired remote');
        });
        const newCleanup = vi.fn();
        const mount = vi
            .fn((_element: HTMLElement, props: MountProps) => {
                props.subscribeTheme(newListener);
                return newCleanup;
            })
            .mockImplementationOnce((_element, props) => {
                props.subscribeTheme(oldListener);
                return oldCleanup;
            });
        getRemoteMock.mockResolvedValue({ mount });
        const config = validParsedYaml.microFrontends[0];
        const page = (id: string, theme: typeof themeV2 & { brandSeed?: string }) => (
            <MemoryRouter>
                <CustomThemeContext.Provider value={{ theme, updateTheme: vi.fn() }}>
                    <ThemeProvider theme={theme}>
                        <MFEBaseConfigurablePage config={{ ...config, id }} />
                    </ThemeProvider>
                </CustomThemeContext.Provider>
            </MemoryRouter>
        );
        const view = render(page('old', themeV2));
        await waitFor(() => expect(mount).toHaveBeenCalledTimes(1));
        view.rerender(page('new', themeV2));
        await waitFor(() => expect(mount).toHaveBeenCalledTimes(2));
        view.rerender(page('new', { ...themeV2, brandSeed: '#123456' }));
        expect(oldListener).not.toHaveBeenCalled();
        expect(newListener).toHaveBeenCalledWith(expect.objectContaining({ brandSeed: '#123456' }));
        expect(oldCleanup).toHaveBeenCalledTimes(1);
        view.unmount();
        expect(newCleanup).toHaveBeenCalledTimes(1);
    });

    it('does not mount a late import after the host unmounts', async () => {
        let finish!: (module: unknown) => void;
        const mount = vi.fn();
        getRemoteMock.mockImplementationOnce(
            () =>
                new Promise((resolve) => {
                    finish = resolve;
                }),
        );
        unwrapModuleMock.mockResolvedValueOnce({ mount });
        const view = renderPage(validParsedYaml.microFrontends[0]);
        view.unmount();
        await act(async () => {
            finish({ mount });
        });
        expect(mount).not.toHaveBeenCalled();
    });

    it.each([
        ['var', 'webpack'],
        ['esm', 'vite'],
    ])('registers %s from %s', async (format, from) => {
        const entry = validParsedYaml.microFrontends[0];
        const config = format === 'var' ? entry : { ...entry, format, from };
        await act(async () => {
            renderPage(config);
        });
        expect(setRemoteMock).toHaveBeenCalledWith('exampleApplication', { url: entry.remoteEntry, format, from });
    });

    it('renders the container div', () => {
        const yaml = validParsedYaml.microFrontends[0];
        render(
            <MemoryRouter>
                <ThemeProvider theme={sampleTheme as any}>
                    <MFEBaseConfigurablePage config={yaml} />
                </ThemeProvider>
            </MemoryRouter>,
        );
        const container = screen.getByTestId('mfe-configurable-container');
        expect(container).toBeInTheDocument();
    });

    it('accepts a legacy webpack mount returning null', async () => {
        const mount = vi.fn(() => null);
        getRemoteMock.mockResolvedValue(mount);
        unwrapModuleMock.mockResolvedValue(mount);
        const view = renderPage(validParsedYaml.microFrontends[0]);
        await waitFor(() =>
            expect(trackEventMock).toHaveBeenCalledWith(expect.objectContaining({ outcome: 'success' })),
        );
        expect(mount).toHaveBeenCalledTimes(1);
        view.unmount();
    });

    it.each([null, undefined, 42])('reports a load error for an ESM mount returning %s', async (value) => {
        getRemoteMock.mockResolvedValue({ mount: () => value });
        renderPage({ ...validParsedYaml.microFrontends[0], format: 'esm' });
        await waitFor(() =>
            expect(trackEventMock).toHaveBeenCalledWith(expect.objectContaining({ outcome: 'load_error' })),
        );
    });

    it('reports an asynchronous mount and invokes its eventual cleanup', async () => {
        const cleanup = vi.fn();
        getRemoteMock.mockResolvedValue({ mount: async () => cleanup });
        renderPage({ ...validParsedYaml.microFrontends[0], format: 'esm' });
        await waitFor(() =>
            expect(trackEventMock).toHaveBeenCalledWith(expect.objectContaining({ outcome: 'load_error' })),
        );
        expect(cleanup).toHaveBeenCalledTimes(1);
    });

    it('reports an asynchronous cleanup and observes its rejection', async () => {
        const error = new Error('cleanup rejected');
        const log = vi.spyOn(console, 'error');
        try {
            getRemoteMock.mockResolvedValue({
                mount: () => async () => {
                    throw error;
                },
            });
            const view = renderPage(validParsedYaml.microFrontends[0]);
            await waitFor(() =>
                expect(trackEventMock).toHaveBeenCalledWith(expect.objectContaining({ outcome: 'success' })),
            );
            view.unmount();
            await waitFor(() =>
                expect(log).toHaveBeenCalledWith('[MFE Loader] Remote cleanup failed', 'example-1', error),
            );
            expect(log).toHaveBeenCalledWith('[MFE Loader] Remote cleanup must be synchronous', 'example-1');
        } finally {
            log.mockRestore();
        }
    });

    it('dispatches current router location on remote navigation and browser back until unmount', async () => {
        let history!: ReturnType<typeof useHistory>;
        const listener = vi.fn();
        const mount = vi.fn((_element: HTMLElement, _props: MountProps) => vi.fn());
        getRemoteMock.mockResolvedValue({ mount });
        window.addEventListener('datahub:mfe-location', listener);
        try {
            const view = renderPage(
                {
                    ...validParsedYaml.microFrontends[0],
                    id: 'data-agents-settings',
                    slot: 'settings',
                    path: '/settings/data-agents',
                },
                undefined,
                (routerHistory) => {
                    history = routerHistory;
                },
            );
            await waitFor(() => expect(mount).toHaveBeenCalledTimes(1));
            const props = mount.mock.calls[0][1];
            expect(props).toMatchObject({
                contractVersion: 1,
                slot: 'nav.page',
                area: 'settings',
                basePath: '/settings/data-agents',
            });
            act(() => props.navigate('/datasets?tab=details#description'));
            expect(listener).toHaveBeenLastCalledWith(
                expect.objectContaining({
                    detail: { pathname: '/datasets', search: '?tab=details', hash: '#description' },
                }),
            );
            act(() => history.goBack());
            expect(listener).toHaveBeenLastCalledWith(
                expect.objectContaining({ detail: { pathname: '/settings/data-agents', search: '', hash: '' } }),
            );
            expect(mount).toHaveBeenCalledTimes(1);
            view.unmount();
            act(() => history.push('/another'));
            expect(listener).toHaveBeenCalledTimes(2);
        } finally {
            window.removeEventListener('datahub:mfe-location', listener);
        }
    });

    it('prefers a named ESM mount over a default component', async () => {
        const cleanup = vi.fn();
        const mount = vi.fn(() => cleanup);
        const App = vi.fn();
        getRemoteMock.mockResolvedValue({ mount, default: App });
        unwrapModuleMock.mockResolvedValue(App);
        const view = renderPage({ ...validParsedYaml.microFrontends[0], format: 'esm', from: 'vite' });
        await waitFor(() => expect(mount).toHaveBeenCalledTimes(1));
        expect(App).not.toHaveBeenCalled();
        view.unmount();
        expect(cleanup).toHaveBeenCalledTimes(1);
    });

    it('calls mount on dynamic import', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        // Setup mocks for federation methods
        const mountFn = vi.fn(() => vi.fn()); // returns cleanup function
        getRemoteMock.mockResolvedValue({ mount: mountFn });
        unwrapModuleMock.mockResolvedValue({ mount: mountFn });

        await act(async () => {
            renderPage(yaml);
        });
        const container = screen.getByTestId('mfe-configurable-container');
        expect(container).toBeInTheDocument();
    });

    it('actually calls the mount function with the container and options', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        const mountFn = vi.fn(() => vi.fn());
        getRemoteMock.mockResolvedValue({ mount: mountFn });
        unwrapModuleMock.mockResolvedValue({ mount: mountFn });

        await act(async () => {
            renderPage(yaml);
        });

        const container = screen.getByTestId('mfe-configurable-container');
        const mountTarget = container.querySelector('div');
        expect(mountFn).toHaveBeenCalledWith(
            mountTarget,
            expect.objectContaining({ contractVersion: 1, slot: 'nav.page' }),
        );
    });

    it('shows error UI when remote module times out', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        // Mock getRemote to never resolve
        getRemoteMock.mockImplementation(() => new Promise(() => {}));
        unwrapModuleMock.mockResolvedValue({});

        vi.useFakeTimers();

        renderPage(yaml);

        // Advance timers to trigger timeout
        act(() => {
            vi.advanceTimersByTime(10000);
        });

        // Wait for the error message to appear with a timeout
        await vi.waitFor(
            () => {
                expect(screen.getByText(`${yaml.label} is not available at this time`)).toBeInTheDocument();
            },
            { timeout: 1000 },
        );

        vi.useRealTimers();
    }, 10000); // Increase test timeout

    it('uses the loadTimeoutMs resolved from the MFE config yaml as the remote load timeout', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        // Mock getRemote to never resolve so only the timeout can settle the race
        getRemoteMock.mockImplementation(() => new Promise(() => {}));
        unwrapModuleMock.mockResolvedValue({});

        vi.useFakeTimers();

        renderPage(yaml, 1000);

        // Just under the configured timeout: no error yet
        await act(async () => {
            vi.advanceTimersByTime(999);
        });
        expect(screen.queryByText(`${yaml.label} is not available at this time`)).toBeNull();

        // Crossing the configured timeout triggers the error state well before the 10000ms default
        act(() => {
            vi.advanceTimersByTime(1);
        });
        await vi.waitFor(
            () => {
                expect(screen.getByText(`${yaml.label} is not available at this time`)).toBeInTheDocument();
            },
            { timeout: 1000 },
        );

        vi.useRealTimers();
    }, 10000);

    it('falls back to a 10000ms load timeout when the yaml specifies no loadTimeoutMs', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        getRemoteMock.mockImplementation(() => new Promise(() => {}));
        unwrapModuleMock.mockResolvedValue({});

        vi.useFakeTimers();

        renderPage(yaml, undefined);

        // Just under the default timeout: no error yet
        await act(async () => {
            vi.advanceTimersByTime(9999);
        });
        expect(screen.queryByText(`${yaml.label} is not available at this time`)).toBeNull();

        act(() => {
            vi.advanceTimersByTime(1);
        });
        await vi.waitFor(
            () => {
                expect(screen.getByText(`${yaml.label} is not available at this time`)).toBeInTheDocument();
            },
            { timeout: 1000 },
        );

        vi.useRealTimers();
    }, 10000);

    it('tracks a page view and a successful load', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        const mountFn = vi.fn(() => vi.fn());
        getRemoteMock.mockResolvedValue({ mount: mountFn });
        unwrapModuleMock.mockResolvedValue({ mount: mountFn });

        await act(async () => {
            renderPage(yaml, 5000);
        });

        expect(trackEventMock).toHaveBeenCalledWith({
            type: 'MfePageViewEvent',
            mfeId: yaml.id,
            mfeLabel: yaml.label,
            mfePath: yaml.path,
        });
        expect(trackEventMock).toHaveBeenCalledWith(
            expect.objectContaining({
                type: 'MfeLoadEvent',
                mfeId: yaml.id,
                outcome: 'success',
                loadTimeoutMs: 5000,
                durationMs: expect.any(Number),
            }),
        );
        expect(trackEventMock.mock.calls.filter(([event]) => event.type === 'MfeLoadEvent')).toHaveLength(1);
    });

    it('tracks a timed-out load', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        getRemoteMock.mockImplementation(() => new Promise(() => {}));

        vi.useFakeTimers();
        renderPage(yaml, 1000);
        await act(async () => {
            vi.advanceTimersByTime(1000);
        });

        await vi.waitFor(() => {
            expect(trackEventMock).toHaveBeenCalledWith(
                expect.objectContaining({ type: 'MfeLoadEvent', mfeId: yaml.id, outcome: 'timeout' }),
            );
        });
        vi.useRealTimers();
    });

    it('tracks a failed remote load', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        getRemoteMock.mockRejectedValue(new Error('remoteEntry.js returned 503'));

        await act(async () => {
            renderPage(yaml);
        });

        await vi.waitFor(() => {
            expect(trackEventMock).toHaveBeenCalledWith(
                expect.objectContaining({ type: 'MfeLoadEvent', mfeId: yaml.id, outcome: 'load_error' }),
            );
        });
    });

    it('tracks a load whose remote exposes no mount function', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        getRemoteMock.mockResolvedValue({});
        unwrapModuleMock.mockResolvedValue({ notMount: 42 });

        await act(async () => {
            renderPage(yaml);
        });

        await vi.waitFor(() => {
            expect(trackEventMock).toHaveBeenCalledWith(
                expect.objectContaining({ type: 'MfeLoadEvent', mfeId: yaml.id, outcome: 'invalid_mount' }),
            );
        });
    });

    it('shows error UI when enabled flag is false', async () => {
        const yaml = {
            ...validParsedYaml.microFrontends[0],
            flags: { enabled: false, showInNav: true },
        };

        render(
            <MemoryRouter>
                <ThemeProvider theme={sampleTheme as any}>
                    <MFEBaseConfigurablePage config={yaml} />
                </ThemeProvider>
            </MemoryRouter>,
        );

        // Check that the error message is displayed
        expect(screen.getByText(`${yaml.label} is disabled.`)).toBeInTheDocument();
    });
});
