import yaml from 'js-yaml';
import React, { useEffect, useState } from 'react';
import { Route, Switch, matchPath } from 'react-router';

import { DEFAULT_LOAD_TIMEOUT_MS, MFEBaseConfigurablePage } from '@app/mfeframework/MFEConfigurableContainer';
import { parseTrustedEsmOrigins, resolveEsmRemoteEntry } from '@app/mfeframework/esmRemoteEntry';
import { PATHS as settingsPaths } from '@app/settingsV2/settingsPaths';
import { NoPageFound } from '@app/sharedV2/NoPageFound';
import { resolveRuntimePath } from '@utils/runtimeBasePath';

interface MFEFlags {
    enabled: boolean;
    showInNav: boolean;
}

// MFEConfig: Type for a valid micro frontend config entry.
export interface MFEConfig {
    id: string;
    label: string;
    path: string;
    slot?: 'app' | 'settings';
    remoteEntry: string;
    format?: 'var' | 'esm';
    from?: 'webpack' | 'vite';
    // Must look like 'myRemoteModule/mount' which is exposed remote followed by exposed mount function inside it
    module: string;
    flags: MFEFlags;
    navIcon: string;
}

// MFESchema: The overall config schema.
export interface MFESchema {
    topLevelMenuTitle: string;
    subNavigationMode: boolean;
    microFrontends: MFEConfig[];
    trustedEsmOrigins?: string[];
    // Optional remote-module load timeout, applied to every MFE. Falls back to DEFAULT_LOAD_TIMEOUT_MS.
    loadTimeoutMs?: number;
}

const REQUIRED_FIELDS: (keyof MFEConfig)[] = ['id', 'label', 'path', 'remoteEntry', 'module', 'flags', 'navIcon'];

/**
 * parseLoadTimeoutMs:
 * - Normalizes an optional loadTimeoutMs value from the yaml.
 * - Returns undefined (so the caller falls back to the next level) when absent or unusable,
 *   rather than rejecting the surrounding config: a bad timeout should never take an MFE offline.
 */
// setTimeout stores its delay as a signed 32-bit int; anything larger fires after ~1 ms.
const MAX_LOAD_TIMEOUT_MS = 2_147_483_647;

function parseLoadTimeoutMs(value: unknown, context: string): number | undefined {
    if (value === undefined || value === null) return undefined;
    if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0 || value > MAX_LOAD_TIMEOUT_MS) {
        console.error(
            `[MFE Loader] Ignoring invalid loadTimeoutMs for ${context}; expected a positive number up to ${MAX_LOAD_TIMEOUT_MS}:`,
            value,
        );
        return undefined;
    }
    return value;
}

/**
 * validateMFEConfig:
 * - Validates a single micro frontend config entry.
 * - Collects all validation errors for the entry.
 * - Returns the valid MFEConfig if no errors, otherwise returns null and logs all errors.
 */
function validateMFEConfig(entry: any, trustedOrigins: Set<string>): MFEConfig | null {
    let config = entry;
    if (!config || typeof config !== 'object') return null;
    const errors: string[] = [];

    const { placement } = entry;
    if (placement !== undefined) {
        if (!placement || typeof placement !== 'object' || Array.isArray(placement)) {
            console.error('[MFE Loader] Invalid placement', entry.id);
            return null;
        }
        if ((placement.slot ?? 'nav.page') !== 'nav.page') errors.push('Invalid page placement');
        config = {
            ...entry,
            path: placement.path,
            slot: placement.area ?? 'app',
            navIcon: placement.navIcon,
            flags: { ...entry.flags, showInNav: placement.showInNav },
        };
    }
    if (config.slot !== undefined && !['app', 'settings'].includes(config.slot)) errors.push('Invalid page area');
    REQUIRED_FIELDS.forEach((field) => {
        if (config[field] === undefined || config[field] === null) {
            errors.push(`[MFE Loader] Missing required field: ${field}`);
        }
    });
    if (typeof config.id !== 'string') errors.push('[MFE Loader] id must be a string');
    if (typeof config.label !== 'string') errors.push('[MFE Loader] label must be a string');
    if (typeof config.path !== 'string' || !config.path.startsWith('/'))
        errors.push('[MFE Loader] path must be a string starting with "/"');
    if (config.slot === 'settings' && (typeof config.path !== 'string' || !/^\/settings\/[^/]/.test(config.path)))
        errors.push('Settings placement requires a path under /settings/');
    if (
        config.slot === 'settings' &&
        typeof config.path === 'string' &&
        settingsPaths.some(({ path }) => matchPath(config.path, { path: `/settings/${path}` }))
    ) {
        errors.push('Settings placement overlaps a built-in route');
    }
    if (typeof config.remoteEntry !== 'string') errors.push('[MFE Loader] remoteEntry must be a string');
    if (typeof config.module !== 'string' || !config.module.includes('/'))
        errors.push('[MFE Loader] module must be a string with pattern "moduleName/functionName"');
    if (typeof config.flags !== 'object' || config.flags === null) errors.push('[MFE Loader] flags must be an object');
    if (config.flags) {
        if (typeof config.flags.enabled !== 'boolean') errors.push('[MFE Loader] flags.enabled must be boolean');
        if (typeof config.flags.showInNav !== 'boolean') errors.push('[MFE Loader] flags.showInNav must be boolean');
    }
    if (typeof config.navIcon !== 'string' || !config.navIcon.length) {
        errors.push('[MFE Loader] navIcon must be a non-empty string');
    }

    if (config.format !== undefined && !['var', 'esm'].includes(config.format)) errors.push('Invalid remote format');
    if (config.from !== undefined && !['webpack', 'vite'].includes(config.from)) errors.push('Invalid remote source');
    if (config.from === 'vite' && config.format !== 'esm') errors.push('Vite remotes require ESM format');
    let { remoteEntry } = config;
    if (config.format === 'esm') {
        try {
            const deploymentBase = new URL(resolveRuntimePath('/'), window.location.origin);
            remoteEntry = resolveEsmRemoteEntry(remoteEntry, deploymentBase, trustedOrigins);
        } catch {
            errors.push('Invalid ESM entry URL');
        }
    }

    // If any errors, log them and return null
    if (errors.length > 0) {
        console.error(`[MFE Loader] Invalid config for entry (id: ${config.id || 'unknown'}):`, errors);
        return null;
    }
    // Otherwise, return as valid MFEConfig
    return { ...config, remoteEntry };
}

/**
 * loadMFEConfigFromYAML:
 * - Loads and parses the YAML config string.
 * - Validates each micro frontend entry, logging errors for invalid entries.
 * - Returns the parsed schema with only valid entries.
 * - Throws only if the overall YAML is malformed or missing the microFrontends array.
 */
export function loadMFEConfigFromYAML(yamlString: string): MFESchema {
    try {
        console.log('[MFE Loader] Raw YAML:', yamlString);
        const parsed = yaml.load(yamlString) as MFESchema;
        // console.log('[MFE Loader] Parsed YAML config:', parsed);
        if (!parsed || !Array.isArray(parsed.microFrontends)) {
            console.error('[MFE Loader] Invalid YAML: missing microFrontends array:', parsed);
            throw new Error('[MFE Loader] Invalid YAML: missing microFrontends array');
        }
        // Validate each entry, filtering out invalid ones
        const routes = new Set<string>();
        const trustedOrigins = parseTrustedEsmOrigins(parsed.trustedEsmOrigins);
        const entries = parsed.microFrontends.map((entry) => validateMFEConfig(entry, trustedOrigins));
        parsed.microFrontends = entries
            .filter((config): config is MFEConfig => config !== null)
            .filter(({ path, slot }) => {
                const basePath = slot === 'settings' ? path : `/mfe${path}`;
                const route = basePath.replace(/\/$/, '').toLowerCase();
                if (routes.has(route)) {
                    console.error('[MFE Loader] Duplicate route:', path);
                    return false;
                }
                routes.add(route);
                return true;
            });
        parsed.loadTimeoutMs = parseLoadTimeoutMs(parsed.loadTimeoutMs, 'the top-level config');
        return parsed;
    } catch (e) {
        console.error('[MFE Loader] Error parsing YAML:', e);
        throw e;
    }
}

async function fetchMFEConfig(): Promise<MFESchema> {
    const response = await fetch(resolveRuntimePath('/mfe/config'));
    if (!response.ok) throw new Error(`Failed to fetch YAML: ${response.statusText}`);
    return loadMFEConfigFromYAML(await response.text());
}

// Reuse a successful registry response for as long as the UI has consumers.
let registryRequest: Promise<MFESchema> | undefined;
let consumers = 0;

function useMFEConfigResult() {
    const [config, setConfig] = useState<MFESchema | null>();
    useEffect(() => {
        let mounted = true;
        consumers += 1;
        registryRequest ??= fetchMFEConfig();
        const request = registryRequest;
        request
            .then((schema) => {
                if (mounted) setConfig(schema);
            })
            .catch((error) => {
                if (registryRequest === request) registryRequest = undefined;
                if (mounted) {
                    console.error('[MFE Loader] Config error:', error);
                    setConfig(null);
                }
            });
        return () => {
            mounted = false;
            consumers -= 1;
            if (!consumers) registryRequest = undefined;
        };
    }, []);
    return config;
}

export function useMFEConfigFromBackend(): MFESchema | null {
    return useMFEConfigResult() ?? null;
}

export function getPlacementRoutes(mfeConfig: MFESchema | null, area: 'app' | 'settings'): JSX.Element[] {
    if (!mfeConfig) return [];
    // TODO- Reintroduce useMemo() hook here. Make it work with getting yaml from api as a react hook.
    return mfeConfig.microFrontends
        .filter((mfe) => (mfe.slot ?? 'app') === area)
        .sort((a, b) => b.path.length - a.path.length)
        .map((mfe) => (
            <Route
                key={mfe.path}
                path={area === 'settings' ? mfe.path : `/mfe${mfe.path}`}
                render={() => (
                    <MFEBaseConfigurablePage
                        config={mfe}
                        loadTimeoutMs={mfeConfig.loadTimeoutMs ?? DEFAULT_LOAD_TIMEOUT_MS}
                    />
                )}
            />
        ));
}

export function useDynamicRoutes(): JSX.Element[] {
    return getPlacementRoutes(useMFEConfigFromBackend(), 'app');
}

export const MFERoutes = () => {
    const routes = useDynamicRoutes();
    console.log('[DynamicRoute] Generated Routes:', routes);
    if (routes.length === 0) {
        return null;
    }
    return (
        <Switch>
            {routes}
            <Route path="/*" component={NoPageFound} />
        </Switch>
    );
};
