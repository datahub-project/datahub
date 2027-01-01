import { useContext } from 'react';

import { HIDE_LINEAGE_IN_SEARCH_CARDS_KEY, SHOW_SEPARATE_SIBLINGS_KEY } from '@app/appConfig/UpdateGlobalFlags';
import { loadFromLocalStorage } from '@app/sharedV2/hooks/useFeatureFlag';
import { AppConfigContext, AppConfigWithoutPolicyPrivileges } from '@src/appConfigContext';

/**
 * Fetch an instance of AppConfig from the React context.
 */
export function useAppConfig() {
    return useContext(AppConfigContext);
}

export function useIsShowAcrylInfoEnabled() {
    const appConfig = useAppConfig();
    return appConfig.config.featureFlags.showAcrylInfo;
}

/** Whether column results in search and the search bar name their dataset (SHOW_SCHEMA_FIELD_PARENT_IN_SEARCH). */
export function useShowSchemaFieldParentInSearch(): boolean {
    const appConfig = useAppConfig();
    return appConfig.config.featureFlags.showSchemaFieldParentInSearch;
}

export function useIsNestedDomainsEnabled() {
    const appConfig = useAppConfig();
    return appConfig.config.featureFlags.nestedDomainsEnabled;
}

/** Whether DataHub's built-in MCP server is on (MCP_SERVER_ENABLED). Off hides every MCP screen. */
export function useIsMcpServerEnabled() {
    const appConfig = useAppConfig();
    return appConfig.config.featureFlags.mcpServerEnabled;
}

export function useBusinessAttributesFlag() {
    const appConfig = useAppConfig();
    return appConfig.config.featureFlags.businessAttributeEntityEnabled;
}

export function useIsAppConfigContextLoaded() {
    const appConfig = useAppConfig();
    return appConfig.loaded;
}

export function useIsEditableDatasetNameEnabled() {
    const appConfig = useAppConfig();
    return appConfig.config.featureFlags.editableDatasetNameEnabled;
}

export function useShowIntroducePage() {
    const appConfig = useAppConfig();
    return appConfig.config.featureFlags.showIntroducePage;
}

/**
 * Hook to check if Context Documents feature is enabled.
 */
export function useIsContextDocumentsEnabled(): boolean {
    const appConfig = useAppConfig();
    return appConfig.config.featureFlags.contextDocumentsEnabled;
}

/**
 * When true, document body edits stay local until the user saves.
 * When false, the editor auto-saves.
 */
export function useIsDocumentExplicitSaveEnabled(): boolean {
    const appConfig = useAppConfig();
    return appConfig.config.featureFlags.documentExplicitSaveEnabled;
}

function useFlagWithLocalStorageSync(key: string, f: (appConfig: AppConfigWithoutPolicyPrivileges) => boolean) {
    const { config, loaded } = useAppConfig();
    const flagValue = f(config);

    if (loaded) return flagValue;
    return loadFromLocalStorage(key);
}

export function useHideLineageInSearchCards() {
    return useFlagWithLocalStorageSync(
        HIDE_LINEAGE_IN_SEARCH_CARDS_KEY,
        (config) => config.featureFlags.hideLineageInSearchCards,
    );
}

export function useIsShowSeparateSiblingsEnabled() {
    return useFlagWithLocalStorageSync(
        SHOW_SEPARATE_SIBLINGS_KEY,
        (config) => config.featureFlags.showSeparateSiblings,
    );
}
