import React from 'react';

import { AppConfig, FeatureFlagsConfig, PersonalSidebarSection, PoliciesConfig, SearchBarApi } from '@types';

/** Feature flags the frontend queries. Deprecated fields are left out. */
export type FeatureFlags = Omit<FeatureFlagsConfig, 'showIngestionPageRedesign' | 'ingestionOnboardingRedesignV1'>;

export type AppConfigWithoutPolicyPrivileges = Omit<AppConfig, 'policiesConfig' | 'featureFlags'> & {
    policiesConfig: Omit<PoliciesConfig, 'platformPrivileges' | 'resourcePrivileges'>;
    featureFlags: FeatureFlags;
};

export const DEFAULT_APP_CONFIG = {
    analyticsConfig: {
        enabled: false,
    },
    policiesConfig: {
        enabled: false,
        platformPrivileges: [],
        resourcePrivileges: [],
    },
    identityManagementConfig: {
        enabled: false,
    },
    managedIngestionConfig: {
        enabled: false,
    },
    lineageConfig: {
        supportsImpactAnalysis: false,
    },
    visualConfig: {
        logoUrl: undefined,
        queriesTab: {
            queriesTabResultSize: 5,
        },
        entityProfiles: {
            domain: {
                defaultTab: null,
            },
        },
        searchResult: {
            enableNameHighlight: false,
        },
    },
    authConfig: {
        tokenAuthEnabled: false,
        allowNoExpiry: false,
        allowedAccessTokenDurations: ['PT1H', 'P1D', 'P7D', 'P30D', 'P90D', 'P180D', 'P365D'],
    },
    telemetryConfig: {
        enableThirdPartyLogging: false,
    },
    testsConfig: {
        enabled: false,
    },
    viewsConfig: {
        enabled: false,
    },
    searchBarConfig: {
        apiVariant: SearchBarApi.AutocompleteForMultiple,
    },
    searchCardConfig: {
        showDescription: false,
    },
    searchFlagsConfig: {
        defaultSkipHighlighting: false,
        searchTemplatesEnabled: false,
    },
    homePageConfig: {
        firstInPersonalSidebar: PersonalSidebarSection.YourAssets,
    },
    featureFlags: {
        readOnlyModeEnabled: false,
        showSearchFiltersV2: true,
        showBrowseV2: true,
        showAcrylInfo: false,
        erModelRelationshipFeatureEnabled: false,
        showAccessManagement: false,
        nestedDomainsEnabled: true,
        platformBrowseV2: false,
        browserTracingEnabled: false,
        browserWebVitalsEnabled: false,
        customFabricTypesEnabled: false,
        createMcpServersEnabled: false,
        businessAttributeEntityEnabled: false,
        dataContractsEnabled: false,
        showApplicationsFeatureToggle: false,
        editableDatasetNameEnabled: false,
        themeV2Enabled: false,
        themeV2Default: false,
        themeV2Toggleable: false,
        themeDarkModeEnabled: false,
        showSeparateSiblings: false,
        maxSiblingGroupUrns: 0,
        schemaFieldCLLEnabled: false,
        schemaFieldLineageIgnoreStatus: false,
        showManageStructuredProperties: false,
        hideDbtSourceInLineage: false,
        showNavBarRedesign: false,
        showAutoCompleteResults: false,
        entityVersioningEnabled: false,
        showHasSiblingsFilter: false,
        showIngestionSourceLastRunControls: false,
        showSearchBarAutocompleteRedesign: false,
        showManageTags: false,
        showIntroducePage: false,
        viewIngestionSourcePrivilegesEnabled: false,
        showLineageExpandMore: false,
        showLineageFilterNodes: false,
        lineageToolbarEnabled: true,
        showDefaultExternalLinks: true,
        showStatsTabRedesign: false,
        showHomePageRedesign: false,
        showProductUpdates: false,
        logicalModelsEnabled: false,
        showHomepageUserRole: false,
        assetSummaryPageV1: false,
        datasetSummaryPageV1: false,
        metricsEnabled: false,
        documentationFileUploadV1: false,
        contextDocumentsEnabled: false,
        documentExplicitSaveEnabled: false,
        entitySnapshottingEnabled: false,
        hideLineageInSearchCards: false,
        dataProductLineageEnabled: false,
        glossaryBasedPoliciesEnabled: false,
        structuredPropertiesInPoliciesEnabled: false,
        multipleDataProductsPerAsset: false,
        showTestsInHealthIcon: false,
        mcpServerEnabled: false,
        i18nEnabled: true,
        showGithubStarPrompt: false,
    },
    chromeExtensionConfig: {
        enabled: false,
        lineageEnabled: false,
    },
};

export const AppConfigContext = React.createContext<{
    config: AppConfigWithoutPolicyPrivileges;
    loaded: boolean;
    refreshContext: () => void;
}>({ config: DEFAULT_APP_CONFIG, loaded: false, refreshContext: () => null });
