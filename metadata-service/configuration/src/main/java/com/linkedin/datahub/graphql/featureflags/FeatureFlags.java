package com.linkedin.datahub.graphql.featureflags;

import com.datahub.context.OperationFingerprint;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.config.resolver.ConfigKeyConstants;
import javax.annotation.Nonnull;
import lombok.Data;

@Data
public class FeatureFlags {
  private boolean showSimplifiedHomepageByDefault = false;
  private boolean lineageSearchCacheEnabled = false;
  private boolean alwaysEmitChangeLog = false;
  private boolean cdcModeChangeLog = false;
  // Moves aspect retention out of the ingest retry loop to a best-effort post-commit path.
  // When false, retention runs inside the retry loop (legacy behavior). When true, retention
  // runs after the upsert transaction commits and never triggers a retry on failure.
  // Lifecycle: introduced for scale. Default OFF. Sunset target: remove in-tx retention block
  // + this flag once post-commit path is validated in prod.
  private boolean postCommitRetentionEnabled = false;
  // When true (and postCommitRetentionEnabled), coalesce post-commit retention into a Hazelcast-
  // backed buffer drained by RetentionDrainer off the ingest thread. When false, post-commit path
  // (if on) applies retention synchronously. Enabling this boots the shared embedded Hazelcast node
  // (HazelcastInstanceBootstrapCondition). Every ingesting pod (GMS or MCE consumer) runs the
  // drainer — RetentionBufferSchedulingConfig enables scheduling wherever the buffer is wired — and
  // all pods share one map + one cluster-wide drain lock, so exactly one drains per tick.
  // Lifecycle: introduced for scale. Default OFF.
  private boolean retentionBufferEnabled = false;
  private boolean readOnlyModeEnabled = false;
  private boolean showSearchFiltersV2 = false;
  private boolean showBrowseV2 = false;
  private boolean platformBrowseV2 = false;
  private PreProcessHooks preProcessHooks;
  private boolean showAcrylInfo = false;
  private boolean erModelRelationshipFeatureEnabled = false;
  private boolean showAccessManagement = false;
  private boolean nestedDomainsEnabled = false;
  private boolean schemaFieldEntityFetchEnabled = false;
  private boolean businessAttributeEntityEnabled = false;
  private boolean dataContractsEnabled = false;
  // Shows the "Show Applications" toggle on the Appearance settings page. Applications are being
  // deprioritized, so the toggle is hidden by default. Does not change the stored global setting.
  private boolean showApplicationsFeatureToggle = false;
  private boolean editableDatasetNameEnabled = false;
  private boolean themeV2Enabled = false;
  private boolean themeV2Default = false;
  private boolean themeV2Toggleable = false;
  // Gates the user-facing light/dark mode toggle and applying the dark color theme.
  // Default OFF until dark mode is ready to ship. Preference is still stored locally when enabled.
  private boolean themeDarkModeEnabled = false;
  private boolean showSeparateSiblings = false;
  private boolean alternateMCPValidation = false;
  private boolean showManageStructuredProperties = false;
  private boolean hideDbtSourceInLineage = false;
  private boolean schemaFieldCLLEnabled = false;
  private boolean schemaFieldLineageIgnoreStatus = false;
  private boolean showNavBarRedesign = false;
  private boolean showAutoCompleteResults = false;
  private boolean dataProcessInstanceEntityEnabled = true;
  private boolean entityVersioning = false;
  private boolean entitySnapshotting = false;
  private boolean showHasSiblingsFilter = false;
  private boolean showIngestionSourceLastRunControls = false;
  private boolean showSearchBarAutocompleteRedesign = false;
  private boolean showManageTags = false;
  private boolean showIntroducePage = false;
  private boolean viewIngestionSourcePrivilegesEnabled = false;
  private boolean showLineageExpandMore = true;
  private boolean showLineageFilterNodes = false;
  private boolean lineageToolbarEnabled = true;
  private boolean showStatsTabRedesign = false;
  private boolean showHomePageRedesign = false;
  private boolean showProductUpdates = false;
  private String productUpdatesJsonUrl;
  private String productUpdatesJsonFallbackResource;
  private boolean logicalModelsEnabled = true;
  private boolean showHomepageUserRole = false;
  // OSS-only GitHub star asks. Cloud turns this off.
  private boolean showGithubStarPrompt = true;
  private boolean assetSummaryPageV1 = false;
  private boolean datasetSummaryPageV1 = false;
  private boolean metricsEnabled = true;
  private boolean showDefaultExternalLinks = true;
  private boolean documentationFileUploadV1 = false;
  private boolean multipleDataProductsPerAsset = false;
  private boolean hideLineageInSearchCards = false;
  private boolean dataProductLineageEnabled = false;
  private boolean contextDocumentsEnabled = false;
  // When true, document body edits stay local until the user saves. When false, the editor
  // auto-saves. Default OFF so existing editors keep the current behavior.
  private boolean documentExplicitSaveEnabled = false;
  private boolean glossaryBasedPoliciesEnabled = false;
  private boolean structuredPropertiesInPoliciesEnabled = false;
  private boolean showTestsInHealthIcon = false;
  private boolean createSchemaVersionIndex = false;
  private boolean aspectMigrationMutatorEnabled = false;
  // How data a newer version wrote (read after a zero-downtime upgrade rollback) is treated:
  // skipped or left out on read when on, failing as it did before this tolerance existed when off.
  // Turn on for a rollback the kinds the newer version added and the deployment used: env
  // UNKNOWN_DATA_TOLERANCE_ENABLED turns on both, and each kind's own env var overrides it.
  // Entity types, aspects and references this version's entity registry doesn't know (not enum
  // values, which unknownEnumToleranceEnabled covers).
  private boolean unknownEntityAspectToleranceEnabled = false;
  // Enum symbols and union members this version's schemas don't define.
  private boolean unknownEnumToleranceEnabled = false;
  // Custom environment names (customFabricType entities) beyond the built-in FabricType values.
  // Off: only built-in envs are accepted, and creating a customFabricType is refused. Meant to be
  // turned on once: turning it off after custom envs are in use rejects writes to those entities.
  private boolean customFabricTypesEnabled = false;
  private boolean i18nEnabled = true;
  private boolean timeseriesAspectBatchLoadEnabled = true;
  private boolean timeseriesAspectAggBatchLoadEnabled = true;
  // Enables browser-side (RUM) OpenTelemetry tracing in the React app. When on, the SPA emits spans
  // (page load, route changes, fetch/GraphQL) that propagate W3C traceparent to the frontend and
  // correlate with backend spans. Spans are exported through the frontend's /otel/v1/traces proxy.
  private boolean browserTracingEnabled = false;
  // Gates browser Core Web Vitals (LCP/CLS/FID/FCP/TTFB) emission as OTel spans. Independent of
  // browserTracingEnabled so vitals can stay off while browser request tracing is validated.
  private boolean browserWebVitalsEnabled = false;
  // Lets admins create scoped MCP servers (/mcp/:slug) next to the default one. Off: only servers
  // already stored in mcpSettings, and the default server's overrides, can be changed.
  private boolean createMcpServersEnabled = false;
  private boolean datasetStatsSummaryBatchLoadEnabled = true;
  private boolean entityHealthBatchLoadEnabled = true;
  private boolean siblingsSearchBatchLoadEnabled = true;
  // When a GraphQL lineage request selects only totals (search cards, sidebars), answer it with
  // a count aggregation over the sibling group instead of walking every sibling's edges.
  private boolean lineageCountOnlyEnabled = false;
  private boolean entityExistsBatchLoadEnabled = true;
  private boolean parentContainersBatchLoadEnabled = true;
  private boolean parentNodesBatchLoadEnabled = true;
  // Kill switch for schema-driven GraphQL aspect optimization. When true, entity hydration fetches
  // only the aspects required by the selected fields. When false, every loader falls back to
  // fetching its full default aspect set (legacy behavior). Default ON.
  private boolean graphQLAspectOptimizationEnabled = true;
  // Kill switch for the reliable hard delete. When true, whole-entity hard deletes delete only what
  // existed when the request arrived; false restores the previous delete behavior. The default is
  // set in application.yaml (featureFlags.reliableHardDelete).
  private boolean reliableHardDelete;
  // Turns on DataHub's built-in MCP server: /mcp on the datahub-ai-service, and the MCP settings
  // page and home page module in the UI. On by default from v1.10.0.
  private boolean mcpServerEnabled = true;
  private boolean structuredPropertyGraphEdgesEnabled = true;

  /** Per-operation read: the operation's resolved value, else the bound one. */
  public boolean isMetricsEnabled(@Nonnull final OperationFingerprint operation) {
    return operation.getConfig(ConfigKeyConstants.FeatureFlags.METRICS_ENABLED, metricsEnabled);
  }
}
