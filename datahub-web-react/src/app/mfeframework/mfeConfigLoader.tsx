import yaml from 'js-yaml';
import React, { useEffect, useState } from 'react';
import { Route, Switch } from 'react-router';

import { DEFAULT_LOAD_TIMEOUT_MS, MFEBaseConfigurablePage } from '@app/mfeframework/MFEConfigurableContainer';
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

export type EntityTabConfig = Omit<MFEConfig, 'path' | 'navIcon' | 'slot' | 'flags'> & {
    flags: { enabled: boolean };
    placement: { slot: 'entity.detail.tab'; tabName: string; entityTypes: string[] };
};

// MFESchema: The overall config schema.
export interface MFESchema {
    topLevelMenuTitle: string;
    subNavigationMode: boolean;
    microFrontends: MFEConfig[];
    entityTabs?: EntityTabConfig[];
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
function validateMFEConfig(entry: any): MFEConfig | EntityTabConfig | null {
    let config = entry;
    if (!config || typeof config !== 'object') return null;
    const errors: string[] = [];

    const { placement } = entry;
    const entityTab = placement?.slot === 'entity.detail.tab';
    if (placement !== undefined) {
        if (!placement || typeof placement !== 'object' || Array.isArray(placement)) {
            console.error('[MFE Loader] Invalid placement', entry.id);
            return null;
        }
        if (entityTab) {
            if (
                ['path', 'navIcon', 'slot'].some((key) => key in entry) ||
                entry.flags?.showInNav !== undefined ||
                !Array.isArray(placement.entityTypes) ||
                !placement.entityTypes.length ||
                !placement.entityTypes.every((t: unknown) => typeof t === 'string' && t.trim()) ||
                typeof placement.tabName !== 'string' ||
                !placement.tabName.trim() ||
                ['path', 'navIcon', 'showInNav', 'area'].some((key) => key in placement)
            )
                errors.push('Invalid entity tab placement');
        } else {
            if ((placement.slot ?? 'nav.page') !== 'nav.page' || 'tabName' in placement || 'entityTypes' in placement)
                errors.push('Invalid page placement');
            config = {
                ...entry,
                path: placement.path,
                slot: placement.area ?? 'app',
                navIcon: placement.navIcon,
                flags: { ...entry.flags, showInNav: placement.showInNav },
            };
        }
    }
    if (!entityTab && config.slot !== undefined && !['app', 'settings'].includes(config.slot))
        errors.push('Invalid page area');
    REQUIRED_FIELDS.forEach((field) => {
        if (entityTab && (field === 'path' || field === 'navIcon')) return;
        if (config[field] === undefined || config[field] === null) {
            errors.push(`[MFE Loader] Missing required field: ${field}`);
        }
    });
    if (typeof config.id !== 'string') errors.push('[MFE Loader] id must be a string');
    if (typeof config.label !== 'string') errors.push('[MFE Loader] label must be a string');
    if (!entityTab && (typeof config.path !== 'string' || !config.path.startsWith('/')))
        errors.push('[MFE Loader] path must be a string starting with "/"');
    if (config.slot === 'settings' && (typeof config.path !== 'string' || !/^\/settings\/[^/]/.test(config.path)))
        errors.push('Settings placement requires a path under /settings/');
    if (typeof config.remoteEntry !== 'string') errors.push('[MFE Loader] remoteEntry must be a string');
    if (typeof config.module !== 'string' || !config.module.includes('/'))
        errors.push('[MFE Loader] module must be a string with pattern "moduleName/functionName"');
    if (typeof config.flags !== 'object' || config.flags === null) errors.push('[MFE Loader] flags must be an object');
    if (config.flags) {
        if (typeof config.flags.enabled !== 'boolean') errors.push('[MFE Loader] flags.enabled must be boolean');
        if (!entityTab && typeof config.flags.showInNav !== 'boolean')
            errors.push('[MFE Loader] flags.showInNav must be boolean');
    }
    if (!entityTab && (typeof config.navIcon !== 'string' || !config.navIcon.length)) {
        errors.push('[MFE Loader] navIcon must be a non-empty string');
    }

    if (config.format !== undefined && !['var', 'esm'].includes(config.format)) errors.push('Invalid remote format');
    if (config.from !== undefined && !['webpack', 'vite'].includes(config.from)) errors.push('Invalid remote source');
    let { remoteEntry } = config;
    if (config.format === 'esm') {
        try {
            const deploymentBase = new URL(resolveRuntimePath('/'), window.location.origin);
            const url = new URL(remoteEntry, deploymentBase);
            if (
                !remoteEntry?.trim() ||
                !['http:', 'https:'].includes(url.protocol) ||
                url.origin !== window.location.origin ||
                url.username ||
                url.password
            ) {
                errors.push('Expected a same-origin ESM entry');
            }
            remoteEntry = url.href;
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
        const entries = parsed.microFrontends.map(validateMFEConfig);
        const tabs = entries.filter(
            (config): config is EntityTabConfig =>
                config !== null && 'placement' in config && config.placement.slot === 'entity.detail.tab',
        );
        delete parsed.entityTabs;
        if (tabs.length) parsed.entityTabs = tabs;
        parsed.microFrontends = entries
            .filter((config): config is MFEConfig => config !== null && 'path' in config)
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

export function useMFEConfigFromBackend(): MFESchema | null {
    const [config, setConfig] = useState<MFESchema | null>(null);

    useEffect(() => {
        async function fetchConfig() {
            try {
                const response = await fetch(resolveRuntimePath('/mfe/config'));
                if (!response.ok) throw new Error(`Failed to fetch YAML: ${response.statusText}`);
                const yamlText = await response.text();

                if (import.meta.env.DEV) {
                    console.log('[MFE Loader] Fetched YAML: ', yamlText);
                }
                const parsedConfig = loadMFEConfigFromYAML(yamlText);
                setConfig(parsedConfig);
            } catch (e) {
                console.error('[MFE Loader] Config error:', e);
                setConfig(null);
            }
        }
        fetchConfig();
    }, []);

    return config;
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
