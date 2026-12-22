import React, { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory } from 'react-router-dom';
import styled from 'styled-components';
import {
    __federation_method_getRemote as getRemote,
    __federation_method_setRemote as setRemote,
    __federation_method_unwrapDefault as unwrapModule,
} from 'virtual:__federation__';

import analytics, { EventType, MfeLoadOutcome } from '@app/analytics';
import { ErrorComponent } from '@app/mfeframework/ErrorComponent';
import type { MountProps, PresentationTheme, SlotContext } from '@app/mfeframework/contract';
import { MFEConfig } from '@app/mfeframework/mfeConfigLoader';
import { useShowNavBarRedesign } from '@app/useShowNavBarRedesign';
import themeV2 from '@conf/theme/themeV2';
import { useCustomTheme } from '@src/customThemeContext';

// Used when the MFE config yaml specifies no loadTimeoutMs.
export const DEFAULT_LOAD_TIMEOUT_MS = 10000;

const MFEConfigurableContainer = styled.div<{ $isShowNavBarRedesign?: boolean; $settingsPage: boolean }>`
    background-color: ${(props) => props.theme.colors.bg};
    padding: 16px;
    ${({ $settingsPage }) => $settingsPage && 'flex: 1; min-width: 0;'}
    ${(props) =>
        props.$isShowNavBarRedesign &&
        `
        height: 100%;
        overflow: auto;
        box-shadow: ${props.theme.colors.shadowSm};
    `}
    ${(props) =>
        !props.$isShowNavBarRedesign &&
        `
        margin-right: ${props.$settingsPage ? '0' : '24px'};
        margin-bottom: 24px;
    `}
    border-radius: ${(props) => {
        if (props.$isShowNavBarRedesign) return props.theme.styles['border-radius-navbar-redesign'];
        return '8px';
    }};
`;

interface MountMFEParams {
    config: MFEConfig;
    getMountProps: () => MountProps;
    containerElement: HTMLDivElement | null;
    onError: () => void;
    aliveRef: { current: boolean };
    loadTimeoutMs: number;
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
    return typeof (value as PromiseLike<unknown> | null)?.then === 'function';
}

function runCleanup(cleanup: () => unknown, id: string) {
    try {
        const result = cleanup();
        if (isThenable(result)) {
            console.error('[MFE Loader] Remote cleanup must be synchronous', id);
            Promise.resolve(result).catch((error) => console.error('[MFE Loader] Remote cleanup failed', id, error));
        }
    } catch (error) {
        console.error('[MFE Loader] Remote cleanup failed', id, error);
    }
}

async function mountMFE({
    config,
    getMountProps,
    containerElement,
    onError,
    aliveRef,
    loadTimeoutMs,
}: MountMFEParams): Promise<(() => void) | undefined> {
    const { module, remoteEntry } = config;
    const mountStart = performance.now();
    let timedOut = false;

    // Reports how the load ended. Called exactly once per mountMFE call, on every return path.
    const trackLoad = (outcome: MfeLoadOutcome) => {
        analytics.event({
            type: EventType.MfeLoadEvent,
            mfeId: config.id,
            mfeLabel: config.label,
            outcome,
            durationMs: Math.round(performance.now() - mountStart),
            loadTimeoutMs,
        });
    };

    if (import.meta.env.DEV) {
        console.log('MFE id: ', config.id, ' Mounting start ');
    }
    if (!config.flags.enabled) {
        trackLoad('disabled');
        return undefined;
    }
    try {
        if (import.meta.env.DEV) {
            console.log('[HOST] mount path: ', module);
            console.log('[HOST] attempting mount');
        }

        // Parse module string, something like: "myapp/mount"
        const [remoteName, modulePath] = module.split('/');
        const modulePathWithDot = `./${modulePath}`; // Convert "mount" to "./mount"

        if (import.meta.env.DEV) {
            console.log('[HOST] parsed remote name: ', remoteName);
            console.log('[HOST] parsed module path: ', modulePathWithDot);
        }

        // Configure the dynamic remote
        const remoteConfig = {
            url: remoteEntry,
            format: config.format ?? ('var' as const),
            from: config.from ?? ('webpack' as const),
        };
        setRemote(remoteName, remoteConfig);

        // Create a timeout promise that rejects once the configured load timeout elapses
        let timeoutHandle: number | undefined;
        const timeoutPromise = new Promise((_, reject) => {
            timeoutHandle = window.setTimeout(() => {
                timedOut = true;
                reject(new Error(`Timeout loading from remote ${remoteName}, module: ${modulePathWithDot}`));
            }, loadTimeoutMs);
        });

        // Race between getRemote and timeout
        const fetchStart = performance.now();
        if (import.meta.env.DEV) {
            console.log('[HOST] Attempting to load remote module with config:', remoteConfig);
        }
        // Clear the timer once the race settles so it doesn't outlive a successful load or an unmount.
        const remoteModule = await Promise.race([getRemote(remoteName, modulePathWithDot), timeoutPromise]).finally(
            () => window.clearTimeout(timeoutHandle),
        );
        const fetchEnd = performance.now();
        if (import.meta.env.DEV) {
            console.log(`latency for remote module fetch: ${config.id}`, fetchEnd - fetchStart, 'ms');
            console.log('[HOST] Remote module loaded, unwrapping...');
        }
        const unwrapStart = performance.now();
        const namedMount = (remoteModule as { mount?: unknown } | null)?.mount;
        const mod =
            typeof namedMount === 'function' ? namedMount : ((await unwrapModule(remoteModule)) ?? remoteModule);
        const unwrapEnd = performance.now();
        if (import.meta.env.DEV) {
            console.log(`latency for module unwrap: ${config.id}`, unwrapEnd - unwrapStart, 'ms');
            console.log('[HOST] imported mod: ', mod);
            console.log('[HOST] mod type: ', typeof mod);
        }

        const maybeFn =
            typeof mod === 'function'
                ? mod
                : ((mod as any)?.mount ??
                  (typeof (mod as any)?.default === 'function' ? (mod as any).default : (mod as any)?.default?.mount));

        if (!aliveRef.current) {
            console.error('[HOST] import/mount has failed due to timeout.');
            trackLoad('abandoned');
            return undefined;
        }
        if (!containerElement) {
            console.warn('[HOST] ref is null (container div not in DOM');
            trackLoad('container_missing');
            return undefined;
        }

        if (typeof maybeFn !== 'function') {
            if (import.meta.env.DEV) {
                console.warn('MFE id: ', config.id, ' Mounting failed');
                console.warn('[HOST] mount is not a function; got: ', maybeFn);
            }
            onError();
            trackLoad('invalid_mount');
            return undefined;
        }
        const mountFnStart = performance.now();
        const cleanup = maybeFn(containerElement, getMountProps());
        if (isThenable(cleanup)) {
            Promise.resolve(cleanup).then(
                (lateCleanup) => {
                    if (typeof lateCleanup === 'function') runCleanup(() => lateCleanup(), config.id);
                },
                (error) => console.error('[MFE Loader] Async mount failed', config.id, error),
            );
        }
        if (typeof cleanup !== 'function' && (config.format === 'esm' || cleanup != null)) {
            throw new TypeError('MFE mount must return a synchronous cleanup function');
        }
        const mountFnEnd = performance.now();
        if (import.meta.env.DEV) {
            console.log(`latency for mount function execution: ${config.id}`, mountFnEnd - mountFnStart, 'ms');
            console.log('[HOST] mount called');
        }
        const mountEnd = performance.now();
        const latency = mountEnd - mountStart;
        if (import.meta.env.DEV) {
            console.log(`latency for successful MFE id: ${config.id}`, latency, 'ms');
        }
        trackLoad('success');
        return cleanup ? () => runCleanup(cleanup, config.id) : undefined;
    } catch (e) {
        if (import.meta.env.DEV) {
            console.log(`latency for unsuccessful MFE id: ${config.id}`, performance.now() - mountStart, 'ms');
            console.error('[HOST] import/mount failed:', e);
        }
        if (!aliveRef.current) {
            trackLoad('abandoned');
        } else {
            trackLoad(timedOut ? 'timeout' : 'load_error');
            onError();
        }
        return undefined;
    }
}

interface MFEBaseConfigurablePageProps {
    config: MFEConfig;
    // Already resolved from the yaml by useDynamicRoutes (the yaml's loadTimeoutMs, else the default).
    loadTimeoutMs?: number;
}

type ContainerProps = { loadTimeoutMs?: number; config: MFEConfig; context: SlotContext };

const MountedRemote = (props: ContainerProps) => {
    const [{ config, context }] = useState({ config: props.config, context: props.context });
    const { loadTimeoutMs = DEFAULT_LOAD_TIMEOUT_MS } = props;
    const { t } = useTranslation('misc');
    const isShowNavBarRedesign = useShowNavBarRedesign();
    const box = useRef<HTMLDivElement>(null);
    const history = useHistory();
    useEffect(() => {
        return history.listen(() => {
            const { pathname, search, hash } = history.location;
            window.dispatchEvent(new CustomEvent('datahub:mfe-location', { detail: { pathname, search, hash } }));
        });
    }, [history]);
    const [failedConfig, setFailedConfig] = useState<ContainerProps['config']>();
    const hasError = failedConfig === config;
    const { theme = themeV2 } = useCustomTheme();
    const snapshot = useRef<PresentationTheme>(theme);
    const listeners = useRef(new Set<(value: PresentationTheme) => void>());
    useLayoutEffect(() => {
        const { id, brandSeed, colors, styles }: PresentationTheme = theme;
        snapshot.current = { id, brandSeed, colors, styles };
        listeners.current.forEach((listener) => {
            try {
                listener(snapshot.current);
            } catch (error) {
                console.error('[MFE Loader] Theme subscriber failed', error);
                setFailedConfig(config);
            }
        });
    }, [theme, config]);

    useEffect(() => {
        if (hasError) return undefined;
        const aliveRef = { current: true };
        const subscriptions = listeners.current;
        let cleanup: (() => void) | undefined;

        analytics.event({
            type: EventType.MfePageViewEvent,
            mfeId: config.id,
            mfeLabel: config.label,
            mfePath: config.path,
        });

        mountMFE({
            config,
            getMountProps: () => ({
                contractVersion: 1,
                ...context,
                theme: snapshot.current,
                navigate: (path) => history.push(path),
                subscribeTheme: (listener) => {
                    const registration = (value: PresentationTheme) => listener(value);
                    if (aliveRef.current) subscriptions.add(registration);
                    return () => subscriptions.delete(registration);
                },
            }),
            containerElement: box.current,
            onError: () => setFailedConfig(config),
            aliveRef,
            loadTimeoutMs,
        }).then((cleanupFn) => {
            if (aliveRef.current) cleanup = cleanupFn;
            else cleanupFn?.();
        });

        return () => {
            aliveRef.current = false;
            subscriptions.clear();
            if (cleanup) {
                if (import.meta.env.DEV) {
                    console.log('[HOST] Executing cleanup method provided by mount');
                }
                const cleanupStart = performance.now();
                cleanup();
                const cleanupEnd = performance.now();
                if (import.meta.env.DEV) {
                    console.log(`latency for cleanup execution: ${config.id}`, cleanupEnd - cleanupStart, 'ms');
                }
            }
        };
    }, [config, context, hasError, history, loadTimeoutMs]);

    if (hasError) {
        return <ErrorComponent message={t('mfeframework.notAvailableError', { label: props.config.label })} />;
    }
    if (!config.flags.enabled) {
        return <ErrorComponent message={t('mfeframework.disabledError', { label: props.config.label })} />;
    }

    return (
        <MFEConfigurableContainer
            $settingsPage={context.area === 'settings'}
            $isShowNavBarRedesign={isShowNavBarRedesign}
            data-testid="mfe-configurable-container"
        >
            <div ref={box} style={{ minHeight: 480 }} />
        </MFEConfigurableContainer>
    );
};

export function MFEContainer(props: ContainerProps) {
    const { config, context, loadTimeoutMs } = props;
    const key = JSON.stringify([
        config.id,
        config.module,
        config.remoteEntry,
        config.from,
        config.format,
        config.flags.enabled,
        context.slot,
        context.area,
        context.basePath,
        loadTimeoutMs,
    ]);
    return <MountedRemote key={key} {...props} />;
}

export const MFEBaseConfigurablePage = ({ config, loadTimeoutMs }: MFEBaseConfigurablePageProps) => (
    <MFEContainer
        config={config}
        loadTimeoutMs={loadTimeoutMs}
        context={{
            slot: 'nav.page',
            area: config.slot ?? 'app',
            basePath: config.slot === 'settings' ? config.path : `/mfe${config.path}`,
        }}
    />
);
