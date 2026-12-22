import { act, render, screen } from '@testing-library/react';
import React from 'react';
import { MemoryRouter } from 'react-router-dom';
import { ThemeProvider } from 'styled-components';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { MFEConfigContext } from '@app/mfeframework/MFEConfigContext';
import { MFEBaseConfigurablePage, MFEMount } from '@app/mfeframework/MFEConfigurableContainer';
import { SlotContext } from '@app/mfeframework/slots/slotTypes';
import * as navBarHooks from '@app/useShowNavBarRedesign';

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
vi.mock('react-router-dom', async () => {
    const actual = await vi.importActual<any>('react-router-dom');
    return {
        ...actual,
        useHistory: () => ({ push: pushMock }),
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
        render(
            <MemoryRouter>
                <ThemeProvider theme={sampleTheme as any}>
                    <MFEBaseConfigurablePage config={yaml} loadTimeoutMs={loadTimeoutMs} />
                </ThemeProvider>
            </MemoryRouter>,
        );
    };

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
            expect.objectContaining({ slot: 'nav.page', contractVersion: expect.any(String) }),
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

    it('applies the shared config loadTimeoutMs to a slot mount that is not given one', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        getRemoteMock.mockImplementation(() => new Promise(() => {}));
        unwrapModuleMock.mockResolvedValue({});

        vi.useFakeTimers();

        render(
            <MemoryRouter>
                <ThemeProvider theme={sampleTheme as any}>
                    <MFEConfigContext.Provider
                        value={{
                            provided: true,
                            loading: false,
                            config: {
                                topLevelMenuTitle: '',
                                subNavigationMode: false,
                                microFrontends: [],
                                loadTimeoutMs: 1000,
                            },
                        }}
                    >
                        <MFEMount
                            config={yaml}
                            ctx={{
                                slot: 'entity.detail.tab',
                                contractVersion: '1.0.0',
                                entity: { urn: 'urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD)', type: 'DATASET' },
                            }}
                        />
                    </MFEConfigContext.Provider>
                </ThemeProvider>
            </MemoryRouter>,
        );

        await act(async () => {
            vi.advanceTimersByTime(999);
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

    it('does not mount a remote with a stale context when the context changes mid-load', async () => {
        const yaml = validParsedYaml.microFrontends[0];
        const mountFn = vi.fn(() => vi.fn());
        let finishFirstLoad: (value: unknown) => void = () => {};
        getRemoteMock
            .mockImplementationOnce(
                () =>
                    new Promise((resolve) => {
                        finishFirstLoad = resolve;
                    }),
            )
            .mockImplementationOnce(() => Promise.resolve({ mount: mountFn }));
        unwrapModuleMock.mockImplementation(async (mod) => mod);
        const ctxFor = (urn: string): SlotContext => ({
            slot: 'entity.detail.tab',
            contractVersion: '1.0.0',
            entity: { urn, type: 'DATASET' },
        });
        const ui = (ctx: SlotContext) => (
            <MemoryRouter>
                <ThemeProvider theme={sampleTheme as any}>
                    <MFEMount config={yaml} ctx={ctx} />
                </ThemeProvider>
            </MemoryRouter>
        );

        const { rerender } = render(ui(ctxFor('urn:li:dataset:petshop_orders_old')));
        rerender(ui(ctxFor('urn:li:dataset:petshop_orders_new')));
        await vi.waitFor(() => expect(mountFn).toHaveBeenCalledTimes(1));

        // The first load finishes after the context changed: it must not mount.
        await act(async () => {
            finishFirstLoad({ mount: mountFn });
        });

        expect(mountFn).toHaveBeenCalledTimes(1);
        expect((mountFn.mock.calls[0] as any[])[1].entity.urn).toBe('urn:li:dataset:petshop_orders_new');
    });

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

    // `path` is optional on an entry since slot placements have none; a page view never reports `undefined`.
    it('tracks a page view with an empty path for an entry that has none', async () => {
        const withoutPath = { ...validParsedYaml.microFrontends[0], path: undefined };
        const mountFn = vi.fn(() => vi.fn());
        getRemoteMock.mockResolvedValue({ mount: mountFn });
        unwrapModuleMock.mockResolvedValue({ mount: mountFn });

        await act(async () => {
            renderPage(withoutPath, 5000);
        });

        expect(trackEventMock).toHaveBeenCalledWith(expect.objectContaining({ type: 'MfePageViewEvent', mfePath: '' }));
    });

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

describe('MFEMount onError', () => {
    beforeEach(() => {
        vi.clearAllMocks();
        vi.spyOn(console, 'error').mockImplementation(() => {});
    });

    const tile = {
        id: 'tile',
        label: 'Tile',
        remoteEntry: 'http://localhost:3002/remoteEntry.js',
        module: 'tile/mount',
        flags: { enabled: true },
        placement: { slot: 'home.tile', contractVersion: '1.0.0' },
    };
    const ctx = { slot: 'home.tile', contractVersion: '1.0.0', navigate: () => {} } as const;

    const renderMount = (onError?: () => void) =>
        render(
            <MemoryRouter>
                <ThemeProvider theme={sampleTheme as any}>
                    <MFEMount config={tile as any} ctx={ctx} onError={onError} />
                </ThemeProvider>
            </MemoryRouter>,
        );

    it('calls onError instead of showing the error panel when the remote fails', async () => {
        getRemoteMock.mockRejectedValue(new Error('remote down'));
        const onError = vi.fn();

        await act(async () => {
            renderMount(onError);
        });

        await vi.waitFor(() => expect(onError).toHaveBeenCalledTimes(1));
        expect(screen.queryByText('Tile is not available at this time')).toBeNull();
    });

    it('still shows the error panel when no onError is given', async () => {
        getRemoteMock.mockRejectedValue(new Error('remote down'));

        await act(async () => {
            renderMount();
        });

        await vi.waitFor(() => expect(screen.getByText('Tile is not available at this time')).toBeInTheDocument());
    });
});
