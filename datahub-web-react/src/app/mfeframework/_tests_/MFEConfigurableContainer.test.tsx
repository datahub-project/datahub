import { act, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { MemoryRouter } from 'react-router-dom';
import { ThemeProvider } from 'styled-components';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { MFEBaseConfigurablePage, MFEContainer } from '@app/mfeframework/MFEConfigurableContainer';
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

// Mock useHistory
const pushMock = vi.fn();
const historyMock = {
    push: pushMock,
    location: { pathname: '/mfe/example/child', search: '?q=1', hash: '#section' },
    listen: vi.fn((_listener: () => void) => () => {}),
};
vi.mock('react-router-dom', async () => {
    const actual = await vi.importActual<any>('react-router-dom');
    return {
        ...actual,
        useHistory: () => historyMock,
    };
});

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
    });

    const renderPage = (yaml: any, loadTimeoutMs?: number) => {
        return render(
            <MemoryRouter>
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
            expect(props.theme).toEqual({
                id: themeV2.id,
                colors: themeV2.colors,
                styles: themeV2.styles,
                brandSeed: undefined,
            });
            expect(props.slot === 'nav.page' && props.basePath).toBe('/mfe/example-mfe-item');
            props.navigate('/datasets');
            unsubscribe = props.subscribeTheme(listener);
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
        const view = render(page(themeV2));
        await waitFor(() => expect(mount).toHaveBeenCalledTimes(1));
        expect(pushMock).toHaveBeenCalledWith('/datasets');
        const onLocation = vi.fn();
        window.addEventListener('datahub:mfe-location', onLocation, { once: true });
        historyMock.listen.mock.lastCall?.[0]();
        expect(onLocation).toHaveBeenCalledWith(expect.objectContaining({ detail: historyMock.location }));
        view.rerender(page({ ...themeV2, brandSeed: '#888888' }));
        expect(listener).toHaveBeenCalledWith(expect.objectContaining({ brandSeed: '#888888' }));
        expect(mount).toHaveBeenCalledTimes(1);
        unsubscribe!();
        view.rerender(page({ ...themeV2, brandSeed: '#999999' }));
        expect(listener).toHaveBeenCalledTimes(1);
        view.unmount();
        expect(cleanup).toHaveBeenCalledTimes(1);
    });

    it('isolates a replacement from the previous remote’s listeners and cleanup', async () => {
        const fail = vi.fn(() => {
            throw Error('Retired remote');
        });
        const mount = vi.fn((_element: HTMLElement, props: MountProps) => {
            props.subscribeTheme(fail);
            return fail;
        });
        unwrapModuleMock.mockResolvedValue({ mount });
        const config = validParsedYaml.microFrontends[0];
        const page = (id: string) => (
            <ThemeProvider theme={themeV2}>
                <MFEBaseConfigurablePage config={{ ...config, id }} />
            </ThemeProvider>
        );
        const view = render(page('old'));
        await waitFor(() => expect(mount).toHaveBeenCalledTimes(1));
        view.rerender(page('new'));
        await waitFor(() => expect(mount).toHaveBeenCalledTimes(2));
        expect(fail).toHaveBeenCalledTimes(1);
        view.unmount();
        expect(fail).toHaveBeenCalledTimes(2);
    });

    it('remounts only when entity identity changes and cleans up on removal', async () => {
        const cleanup = vi.fn();
        const mount = vi.fn(() => cleanup);
        unwrapModuleMock.mockResolvedValue({ mount });
        const config = {
            ...validParsedYaml.microFrontends[0],
            placement: { slot: 'entity.detail.tab' as const, tabName: 'Details', entityTypes: ['dataset'] },
        };
        const page = (urn: string) => (
            <ThemeProvider theme={themeV2}>
                <MFEContainer
                    config={{ ...config }}
                    context={{ slot: 'entity.detail.tab', entity: { urn, type: 'dataset' } }}
                />
            </ThemeProvider>
        );
        const view = render(page('first'));
        await waitFor(() => expect(mount).toHaveBeenCalledTimes(1));
        view.rerender(page('first'));
        expect(cleanup).not.toHaveBeenCalled();
        view.rerender(page('second'));
        await waitFor(() => expect(mount).toHaveBeenCalledTimes(2));
        expect(mount).toHaveBeenLastCalledWith(
            expect.any(HTMLElement),
            expect.objectContaining({ slot: 'entity.detail.tab', entity: { urn: 'second', type: 'dataset' } }),
        );
        expect(cleanup).toHaveBeenCalledTimes(1);
        view.unmount();
        expect(cleanup).toHaveBeenCalledTimes(2);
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
