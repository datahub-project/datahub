package com.linkedin.gms.factory.plugins;

import static com.linkedin.metadata.Constants.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.gms.factory.common.StructuredPropertyGraphEdges;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aliases.sideeffects.AliasesSideEffect;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutator;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.aspect.hooks.AssertionInfoMutator;
import com.linkedin.metadata.aspect.hooks.DomainsSyncMutationHook;
import com.linkedin.metadata.aspect.hooks.FieldPathMutator;
import com.linkedin.metadata.aspect.hooks.IgnoreUnknownMutator;
import com.linkedin.metadata.aspect.hooks.LifecycleStageTransitionHook;
import com.linkedin.metadata.aspect.hooks.OwnershipOwnerTypes;
import com.linkedin.metadata.aspect.hooks.SemanticRefreshMarkerHook;
import com.linkedin.metadata.aspect.hooks.SemanticRefreshSideEffect;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPObserver;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.validation.AssertionAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.AssetSettingsAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.validation.CorpUserCredentialsAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.CorpUserPrivilegedFlagsValidator;
import com.linkedin.metadata.aspect.validation.CreateIfNotExistsValidator;
import com.linkedin.metadata.aspect.validation.CustomFabricTypeDeleteValidator;
import com.linkedin.metadata.aspect.validation.CustomFabricTypeKeyValidator;
import com.linkedin.metadata.aspect.validation.DataHubViewSearchTemplateValidator;
import com.linkedin.metadata.aspect.validation.DataPlatformConnectionAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.DataPlatformConnectionClaimValidator;
import com.linkedin.metadata.aspect.validation.DataPlatformInstanceWriteAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.DataProductDeleteValidator;
import com.linkedin.metadata.aspect.validation.DataProductMembershipAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.DataProductPropertiesParentValidator;
import com.linkedin.metadata.aspect.validation.DomainPropertiesParentValidator;
import com.linkedin.metadata.aspect.validation.DomainWriteAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.ExecutionRequestResultValidator;
import com.linkedin.metadata.aspect.validation.FabricTypeNameFields;
import com.linkedin.metadata.aspect.validation.FabricTypeValidator;
import com.linkedin.metadata.aspect.validation.FieldPathValidator;
import com.linkedin.metadata.aspect.validation.FormAssignmentAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.LifecycleStageValidator;
import com.linkedin.metadata.aspect.validation.LogicalParentAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.LogicalParentFieldPathValidator;
import com.linkedin.metadata.aspect.validation.LogicalParentPlatformValidator;
import com.linkedin.metadata.aspect.validation.McpSettingsValidator;
import com.linkedin.metadata.aspect.validation.MetricUpstreamsValidator;
import com.linkedin.metadata.aspect.validation.PolicyFieldTypeValidator;
import com.linkedin.metadata.aspect.validation.PrivilegeGrantAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.RepositoryLineageDestinationValidator;
import com.linkedin.metadata.aspect.validation.SearchTemplateValidator;
import com.linkedin.metadata.aspect.validation.SemanticContentProfileWriteValidator;
import com.linkedin.metadata.aspect.validation.ServiceDefinitionLargeStringValidator;
import com.linkedin.metadata.aspect.validation.StructuredPropertyPrivilegeConstraintsValidator;
import com.linkedin.metadata.aspect.validation.SystemPolicyValidator;
import com.linkedin.metadata.aspect.validation.TagPrivilegeConstraintsValidator;
import com.linkedin.metadata.aspect.validation.UpstreamMetricsAuthorizationValidator;
import com.linkedin.metadata.aspect.validation.UpstreamMetricsValidator;
import com.linkedin.metadata.aspect.validation.UrlValidator;
import com.linkedin.metadata.aspect.validation.UrnAnnotationValidator;
import com.linkedin.metadata.aspect.validation.UserDeleteValidator;
import com.linkedin.metadata.aspect.validation.VersionPropertiesAuthorizationValidator;
import com.linkedin.metadata.config.AspectSizeValidationConfiguration;
import com.linkedin.metadata.config.PoliciesConfiguration;
import com.linkedin.metadata.config.StructuredPropertiesConfiguration;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateSource;
import com.linkedin.metadata.config.search.SemanticBindingConfig;
import com.linkedin.metadata.config.search.SemanticProfilesConfiguration;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.dataproducts.sideeffects.DataProductAssetsSideEffect;
import com.linkedin.metadata.dataproducts.sideeffects.DataProductUnsetSideEffect;
import com.linkedin.metadata.domains.sideeffects.DomainReferenceDetachSideEffect;
import com.linkedin.metadata.entity.AspectSizePayloadValidator;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.sideeffects.LifecycleVersionSideEffect;
import com.linkedin.metadata.entity.versioning.sideeffects.VersionPropertiesSideEffect;
import com.linkedin.metadata.entity.versioning.sideeffects.VersionSetSideEffect;
import com.linkedin.metadata.entity.versioning.validation.SnapshotPropertiesValidator;
import com.linkedin.metadata.entity.versioning.validation.VersionPropertiesValidator;
import com.linkedin.metadata.entity.versioning.validation.VersionSetPropertiesValidator;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotMarkerMutator;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotPolicyInfoValidator;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriteValidator;
import com.linkedin.metadata.forms.validation.FormPromptValidator;
import com.linkedin.metadata.ingestion.IngestionMetricsEmitter;
import com.linkedin.metadata.ingestion.hooks.IngestionSourceRunSummaryMutator;
import com.linkedin.metadata.ingestion.validation.ExecuteIngestionAuthValidator;
import com.linkedin.metadata.ingestion.validation.IngestionSourceRunEventValidator;
import com.linkedin.metadata.ingestion.validation.ModifyIngestionSourceAuthValidator;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.roles.sideeffects.RoleReferenceDetachSideEffect;
import com.linkedin.metadata.schemafields.sideeffects.SchemaFieldSideEffect;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentRegistry;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateLoader;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateStampHook;
import com.linkedin.metadata.search.semantic.profile.AlwaysEligible;
import com.linkedin.metadata.search.semantic.profile.ConfiguredSemanticProfileRegistry;
import com.linkedin.metadata.search.semantic.profile.SemanticProfileEligibility;
import com.linkedin.metadata.search.semantic.profile.SemanticProfileRegistry;
import com.linkedin.metadata.search.semantic.profile.SemanticVectorGate;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.structuredproperties.hooks.PropertyDefinitionDeleteSideEffect;
import com.linkedin.metadata.structuredproperties.hooks.RelationshipTypeDeleteSideEffect;
import com.linkedin.metadata.structuredproperties.hooks.StructuredPropertiesAssignmentMutator;
import com.linkedin.metadata.structuredproperties.validation.HidePropertyValidator;
import com.linkedin.metadata.structuredproperties.validation.PropertyDefinitionValidator;
import com.linkedin.metadata.structuredproperties.validation.RelationshipSettingsValidator;
import com.linkedin.metadata.structuredproperties.validation.RelationshipTypeDeleteValidator;
import com.linkedin.metadata.structuredproperties.validation.ShowPropertyAsBadgeValidator;
import com.linkedin.metadata.structuredproperties.validation.StructuredPropertiesValidator;
import com.linkedin.metadata.structuredproperties.validation.StructuredPropertyMappingLookup;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@Slf4j
public class SpringStandardPluginConfiguration {
  private static final String ALL = "*";
  private static final String UPSERT = "UPSERT";
  private static final String UPDATE = "UPDATE";
  private static final String CREATE = "CREATE";
  private static final String CREATE_ENTITY = "CREATE_ENTITY";
  private static final String PATCH = "PATCH";
  private static final String DELETE = "DELETE";
  private static final String RESTATE = "RESTATE";
  // Authentication validation should consider all change types as best practice
  private static final List<String> AUTH_CHANGE_TYPE_OPERATIONS =
      List.of(CREATE, CREATE_ENTITY, UPDATE, UPSERT, PATCH, DELETE, RESTATE);

  @Value("${metadataChangeProposal.validation.ignoreUnknown}")
  private boolean ignoreUnknownEnabled;

  @Value("${metadataChangeProposal.validation.extensions.enabled:false}")
  private boolean extensionsEnabled;

  @Value("${featureFlags.aspectMigrationMutatorEnabled:false}")
  private boolean aspectMigrationMutatorEnabled;

  @Value("${featureFlags.structuredPropertyGraphEdgesEnabled:true}")
  private boolean structuredPropertyGraphEdgesFlag;

  @Value("${graphService.type:elasticsearch}")
  private String graphServiceType;

  /**
   * Registers the migration chain as the highest-priority mutation hook. Collects all {@link
   * AspectMigrationMutator} beans (there may be none at first). The chain self-disables once all
   * aspect migrations are complete.
   *
   * <p>Requires the {@code featureFlags.aspectMigrationMutatorEnabled} flag; the chain is disabled
   * otherwise.
   */
  @Bean
  public AspectMigrationMutatorChain aspectMigrationMutatorChain(
      List<AspectMigrationMutator> migrationMutators) {
    List<AspectMigrationMutator> mutators =
        aspectMigrationMutatorEnabled ? new ArrayList<>(migrationMutators) : new ArrayList<>();
    AspectMigrationMutatorChain chain = new AspectMigrationMutatorChain(mutators);
    chain.setConfig(
        AspectPluginConfig.builder()
            .className(AspectMigrationMutatorChain.class.getName())
            .enabled(true)
            .supportedOperations(List.of(ALL))
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build());
    log.info(
        "Initialized AspectMigrationMutatorChain: aspectMigrationMutatorEnabled={}, mutator(s)={}",
        aspectMigrationMutatorEnabled,
        mutators.size());
    return chain;
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.extensions.enabled",
      havingValue = "false")
  public MutationHook ignoreUnknownMutator() {
    return new IgnoreUnknownMutator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(IgnoreUnknownMutator.class.getName())
                .enabled(ignoreUnknownEnabled && !extensionsEnabled)
                .supportedOperations(List.of("*"))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.sideEffects.schemaField.enabled",
      havingValue = "true")
  public MCPSideEffect schemaFieldSideEffect(ConfigurationProvider configurationProvider) {
    var schemaFieldConfig =
        configurationProvider.getMetadataChangeProposal().getSideEffects().getSchemaField();
    boolean domainEnabled = schemaFieldConfig != null && schemaFieldConfig.isDomainEnabled();
    boolean ownershipEnabled = schemaFieldConfig != null && schemaFieldConfig.isOwnershipEnabled();

    List<AspectPluginConfig.EntityAspectName> supported =
        new java.util.ArrayList<>(
            List.of(
                AspectPluginConfig.EntityAspectName.builder()
                    .entityName(Constants.DATASET_ENTITY_NAME)
                    .aspectName(Constants.STATUS_ASPECT_NAME)
                    .build(),
                AspectPluginConfig.EntityAspectName.builder()
                    .entityName(Constants.DATASET_ENTITY_NAME)
                    .aspectName(Constants.SCHEMA_METADATA_ASPECT_NAME)
                    .build()));
    if (domainEnabled) {
      supported.add(
          AspectPluginConfig.EntityAspectName.builder()
              .entityName(Constants.DATASET_ENTITY_NAME)
              .aspectName(Constants.DOMAINS_ASPECT_NAME)
              .build());
    }
    if (ownershipEnabled) {
      supported.add(
          AspectPluginConfig.EntityAspectName.builder()
              .entityName(Constants.DATASET_ENTITY_NAME)
              .aspectName(Constants.OWNERSHIP_ASPECT_NAME)
              .build());
    }

    AspectPluginConfig config =
        AspectPluginConfig.builder()
            .enabled(true)
            .className(SchemaFieldSideEffect.class.getName())
            .supportedOperations(List.of("CREATE", "CREATE_ENTITY", "UPSERT", "RESTATE", "DELETE"))
            .supportedEntityAspectNames(supported)
            .build();

    log.info(
        "Initialized {} (domainEnabled={}, ownershipEnabled={})",
        SchemaFieldSideEffect.class.getName(),
        domainEnabled,
        ownershipEnabled);
    return new SchemaFieldSideEffect()
        .setConfig(config)
        .setDomainEnabled(domainEnabled)
        .setOwnershipEnabled(ownershipEnabled);
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.sideEffects.aliases.enabled",
      havingValue = "true")
  public MCPSideEffect aliasesSideEffect() {
    AspectPluginConfig config =
        AspectPluginConfig.builder()
            .enabled(true)
            .className(AliasesSideEffect.class.getName())
            .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, RESTATE))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName(Constants.DATASET_ENTITY_NAME)
                        .aspectName(Constants.DATASET_KEY_ASPECT_NAME)
                        .build()))
            .build();

    log.info("Initialized {}", AliasesSideEffect.class.getName());
    return new AliasesSideEffect().setConfig(config);
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.sideEffects.dataProductUnset.enabled",
      havingValue = "true")
  public MCPSideEffect dataProductUnsetSideEffect(ConfigurationProvider configurationProvider) {
    // Only enable this side effect if multiple data products per asset feature is disabled
    final boolean multipleDataProductsEnabled =
        configurationProvider.getFeatureFlags().isMultipleDataProductsPerAsset();

    AspectPluginConfig config =
        AspectPluginConfig.builder()
            .enabled(!multipleDataProductsEnabled) // Disable if multiple data products feature is
            // enabled
            .className(DataProductUnsetSideEffect.class.getName())
            .supportedOperations(List.of("CREATE", "CREATE_ENTITY", "UPSERT", "RESTATE"))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName(Constants.DATA_PRODUCT_ENTITY_NAME)
                        .aspectName(Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                        .build()))
            .build();

    log.info(
        "Initialized {} with enabled={}",
        DataProductUnsetSideEffect.class.getName(),
        !multipleDataProductsEnabled);
    return new DataProductUnsetSideEffect().setConfig(config);
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.sideEffects.dataProductAssets.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public MCPSideEffect dataProductAssetsSideEffect(
      @Value("${metadataChangeProposal.sideEffects.dataProductAssets.maxFanoutPerCommit:500}")
          final int maxFanoutPerCommit) {
    // Mirrors Data Product membership onto each member asset's dataProducts aspect so assets are
    // filterable/facetable by Data Product in search. Enabled regardless of the
    // multipleDataProductsPerAsset flag. Uses post-commit MCL before/after to emit patches.
    AspectPluginConfig config =
        AspectPluginConfig.builder()
            .enabled(true)
            .className(DataProductAssetsSideEffect.class.getName())
            .supportedOperations(List.of("CREATE", "CREATE_ENTITY", "UPSERT", "RESTATE", "DELETE"))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName(Constants.DATA_PRODUCT_ENTITY_NAME)
                        .aspectName(Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                        .build(),
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName(Constants.DATA_PRODUCT_ENTITY_NAME)
                        .aspectName(Constants.DATA_PRODUCT_KEY_ASPECT_NAME)
                        .build()))
            .build();

    log.info(
        "Initialized {} with maxFanoutPerCommit={}",
        DataProductAssetsSideEffect.class.getName(),
        maxFanoutPerCommit);
    return new DataProductAssetsSideEffect()
        .setMaxFanoutPerCommit(Math.max(1, maxFanoutPerCommit))
        .setConfig(config);
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.sideEffects.domainReferenceDetach.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public MCPSideEffect domainReferenceDetachSideEffect(
      @Value("${metadataChangeProposal.sideEffects.domainReferenceDetach.maxFanoutPerCommit:500}")
          final int maxFanoutPerCommit) {
    AspectPluginConfig config =
        AspectPluginConfig.builder()
            .enabled(true)
            .className(DomainReferenceDetachSideEffect.class.getName())
            .supportedOperations(List.of("DELETE"))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName(Constants.DOMAIN_ENTITY_NAME)
                        .aspectName(Constants.DOMAIN_KEY_ASPECT_NAME)
                        .build()))
            .build();

    log.info(
        "Initialized {} with maxFanoutPerCommit={}",
        DomainReferenceDetachSideEffect.class.getName(),
        maxFanoutPerCommit);
    return new DomainReferenceDetachSideEffect()
        .setMaxFanoutPerCommit(Math.max(1, maxFanoutPerCommit))
        .setConfig(config);
  }

  @Bean
  public AspectPayloadValidator ingestionSourceRunEventValidator() {
    log.info("Initialized {}", IngestionSourceRunEventValidator.class.getName());
    return new IngestionSourceRunEventValidator()
        .setConfig(IngestionSourceRunEventValidator.pluginConfig());
  }

  @Bean
  public MutationHook ingestionSourceRunSummaryMutator() {
    log.info("Initialized {}", IngestionSourceRunSummaryMutator.class.getName());
    return new IngestionSourceRunSummaryMutator()
        .setConfig(IngestionSourceRunSummaryMutator.pluginConfig());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.sideEffects.roleReferenceDetach.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public MCPSideEffect roleReferenceDetachSideEffect(
      @Value("${metadataChangeProposal.sideEffects.roleReferenceDetach.pageSize:500}")
          final int pageSize,
      @Nullable MetricUtils metricUtils) {
    RoleReferenceDetachSideEffect sideEffect = new RoleReferenceDetachSideEffect();
    sideEffect.setPageSize(Math.max(1, pageSize)).setMetricUtils(metricUtils);
    sideEffect.setConfig(sideEffect.keyDeleteConfig());
    log.info(
        "Initialized {} with pageSize={}",
        RoleReferenceDetachSideEffect.class.getName(),
        sideEffect.getPageSize());
    return sideEffect;
  }

  // Returns null when MeterRegistry/ObjectMapper unavailable
  @Bean
  @ConditionalOnProperty(name = "ingestionMetrics.enabled", havingValue = "true")
  public MCPObserver ingestionMetricsEmitter(
      MeterRegistry meterRegistry, ObjectMapper objectMapper) {
    AspectPluginConfig config =
        AspectPluginConfig.builder()
            .className(IngestionMetricsEmitter.class.getName())
            .enabled(true)
            .supportedOperations(List.of("UPSERT", "CREATE"))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName(EXECUTION_REQUEST_ENTITY_NAME)
                        .aspectName(EXECUTION_REQUEST_RESULT_ASPECT_NAME)
                        .build()))
            .build();
    return new IngestionMetricsEmitter(meterRegistry, objectMapper).setConfig(config);
  }

  @Bean
  public AspectPayloadValidator fieldPathValidator() {
    return new FieldPathValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(FieldPathValidator.class.getName())
                .enabled(true)
                // PATCH is required so patch writes reach the proposed hook, where the field
                // paths carried by the patch's own add/replace values are validated
                .supportedOperations(
                    List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(EDITABLE_SCHEMA_METADATA_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator dataHubExecutionRequestResultValidator() {
    return new ExecutionRequestResultValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(ExecutionRequestResultValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of("UPSERT", "UPDATE"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(EXECUTION_REQUEST_ENTITY_NAME)
                            .aspectName(EXECUTION_REQUEST_RESULT_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator dataPlatformConnectionClaimValidator() {
    return new DataPlatformConnectionClaimValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DataPlatformConnectionClaimValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATA_PLATFORM_CONNECTION_ENTITY_NAME)
                            .aspectName(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator dataPlatformConnectionAuthorizationValidator() {
    return new DataPlatformConnectionAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DataPlatformConnectionAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of(
                        "CREATE",
                        "CREATE_ENTITY",
                        "UPSERT",
                        "UPDATE",
                        "RESTATE",
                        "PATCH",
                        "DELETE"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATA_PLATFORM_CONNECTION_ENTITY_NAME)
                            .aspectName("*")
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator hidePropertyValidator() {
    return new HidePropertyValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(HidePropertyValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(STRUCTURED_PROPERTY_ENTITY_NAME)
                            .aspectName(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator relationshipSettingsValidator() {
    return new RelationshipSettingsValidator()
        .setGraphEdgesEnabled(
            StructuredPropertyGraphEdges.enabled(
                structuredPropertyGraphEdgesFlag, graphServiceType))
        .setConfig(
            AspectPluginConfig.builder()
                .className(RelationshipSettingsValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(STRUCTURED_PROPERTY_ENTITY_NAME)
                            .aspectName(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(RELATIONSHIP_TYPE_ENTITY_NAME)
                            .aspectName(RELATIONSHIP_TYPE_INFO_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator showPropertyAsAssetBadgeValidator() {
    return new ShowPropertyAsBadgeValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(ShowPropertyAsBadgeValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(STRUCTURED_PROPERTY_ENTITY_NAME)
                            .aspectName(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator formPromptValidator() {
    return new FormPromptValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(FormPromptValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(FORM_ENTITY_NAME)
                            .aspectName(FORM_INFO_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator versionPropertiesValidator() {
    return new VersionPropertiesValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(VersionPropertiesValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY, DELETE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.versionProperties.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator versionPropertiesAuthorizationValidator() {
    return new VersionPropertiesAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(VersionPropertiesAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator snapshotPropertiesValidator() {
    return new SnapshotPropertiesValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(SnapshotPropertiesValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY, DELETE, RESTATE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(SNAPSHOT_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator versionSetPropertiesValidator() {
    return new VersionSetPropertiesValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(VersionSetPropertiesValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY, DELETE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(VERSION_SET_ENTITY_NAME)
                            .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  /**
   * Enabled only with version snapshots on, like the marker mutator: no snapshot can exist before,
   * and once on, the flag is never turned off.
   */
  @Bean
  public AspectPayloadValidator versionSnapshotWriteValidator(
      ObjectProvider<VersionSnapshotRules> snapshotRules,
      ConfigurationProvider configurationProvider) {
    // Resolved on first use: the rules read through the entity client, built after plugins.
    return new VersionSnapshotWriteValidator(snapshotRules::getObject)
        .setConfig(
            AspectPluginConfig.builder()
                .className(VersionSnapshotWriteValidator.class.getName())
                .enabled(configurationProvider.getFeatureFlags().isEntitySnapshotting())
                .supportedOperations(
                    List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY, DELETE, RESTATE))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build());
  }

  @Bean
  public AspectPayloadValidator versionSnapshotPolicyInfoValidator() {
    return new VersionSnapshotPolicyInfoValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(VersionSnapshotPolicyInfoValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(VERSION_SNAPSHOT_POLICY_ENTITY_NAME)
                            .aspectName(VERSION_SNAPSHOT_POLICY_INFO_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MCPSideEffect versionPropertiesSideEffect() {
    return new VersionPropertiesSideEffect()
        .setConfig(
            AspectPluginConfig.builder()
                .className(VersionPropertiesSideEffect.class.getName())
                .enabled(true)
                .supportedOperations(List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MCPSideEffect lifecycleVersionSideEffect() {
    return new LifecycleVersionSideEffect()
        .setConfig(
            AspectPluginConfig.builder()
                .className(LifecycleVersionSideEffect.class.getName())
                .enabled(true)
                .supportedOperations(List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(STATUS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MCPSideEffect versionSetSideEffect() {
    return new VersionSetSideEffect()
        .setConfig(
            AspectPluginConfig.builder()
                .className(VersionSetSideEffect.class.getName())
                .enabled(true)
                .supportedOperations(List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(VERSION_SET_ENTITY_NAME)
                            .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.urlValidation.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator urlValidator(ConfigurationProvider configurationProvider) {
    com.linkedin.metadata.config.UrlValidationConfig urlConfig =
        configurationProvider.getMetadataChangeProposal().getValidation().getUrlValidation();

    return new UrlValidator()
        .setAllowHttp(urlConfig != null && urlConfig.isAllowHttp())
        .setExtraDenyHostsList(urlConfig != null ? urlConfig.getExtraDenyHosts() : null)
        .setConfig(
            AspectPluginConfig.builder()
                .className(UrlValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_USER_ENTITY_NAME)
                            .aspectName(CORP_USER_EDITABLE_INFO_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_GROUP_ENTITY_NAME)
                            .aspectName(CORP_GROUP_EDITABLE_INFO_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATASET_ENTITY_NAME)
                            .aspectName(EMBED_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CHART_ENTITY_NAME)
                            .aspectName(EMBED_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DASHBOARD_ENTITY_NAME)
                            .aspectName(EMBED_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName("*")
                            .aspectName(INSTITUTIONAL_MEMORY_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator urnAnnotationValidator() {
    return new UrnAnnotationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(UrnAnnotationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    // Special note: RESTATE is not included to allow out of order restoration of
                    // aspects.
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY"))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build());
  }

  @Bean
  public AspectPayloadValidator UserDeleteValidator() {
    return new UserDeleteValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(UserDeleteValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    // Special note: RESTATE is not included to allow out of order restoration of
                    // aspects.
                    List.of(DELETE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_USER_ENTITY_NAME)
                            .aspectName(ALL)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator corpUserPrivilegedFlagsValidator() {
    return new CorpUserPrivilegedFlagsValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(CorpUserPrivilegedFlagsValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(UPSERT, UPDATE, CREATE, CREATE_ENTITY, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_USER_ENTITY_NAME)
                            .aspectName(CORP_USER_INFO_ASPECT_NAME)
                            .build()))
                .build());
  }

  /**
   * Aspect-level privilege floor on role, group membership, group ownership, and role-scoped invite
   * token writes. API authorization keys on entity type alone, so without this an entity-level edit
   * privilege is enough to write a role grant on any user or group, and Manage User Credentials is
   * enough to stamp a role onto an invite token.
   */
  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.privilegeGrant.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator privilegeGrantAuthorizationValidator() {
    return new PrivilegeGrantAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(PrivilegeGrantAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(AUTH_CHANGE_TYPE_OPERATIONS)
                // Entity names and aspect names are matched in two independent passes, so these
                // entries select the cartesian product rather than the listed pairs. That is fine
                // and intended here: the extra combinations are aspects the entity does not carry
                // (no ownership on corpuser, no group membership on corpGroup), so they are
                // unreachable, and should one ever become reachable, guarding it is what we want.
                // Do not narrow this to exact pairs - it would only shrink a security control.
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_USER_ENTITY_NAME)
                            .aspectName(ROLE_MEMBERSHIP_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_GROUP_ENTITY_NAME)
                            .aspectName(ROLE_MEMBERSHIP_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_USER_ENTITY_NAME)
                            .aspectName(GROUP_MEMBERSHIP_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_USER_ENTITY_NAME)
                            .aspectName(NATIVE_GROUP_MEMBERSHIP_ASPECT_NAME)
                            .build(),
                        // corpGroup only: the Asset Owners policy grants EDIT_ENTITY and
                        // EDIT_GROUP_MEMBERS on owned resources, and corpGroup is the only
                        // privilege-bearing entity with an ownership aspect.
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_GROUP_ENTITY_NAME)
                            .aspectName(OWNERSHIP_ASPECT_NAME)
                            .build(),
                        // Deferred role grant: acceptRole writes roleMembership as the system
                        // actor, so the Manage Policies floor has to be applied when the role is
                        // stored on the invite token.
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(INVITE_TOKEN_ENTITY_NAME)
                            .aspectName(INVITE_TOKEN_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.privilegeConstraints.enabled",
      havingValue = "true")
  public AspectPayloadValidator tagPrivilegeConstraintsValidator() {
    return new TagPrivilegeConstraintsValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(TagPrivilegeConstraintsValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of(
                        "UPSERT",
                        "UPDATE",
                        "CREATE",
                        "CREATE_ENTITY",
                        "RESTATE",
                        "PATCH",
                        "DELETE"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(EDITABLE_SCHEMA_METADATA_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.privilegeConstraints.enabled",
      havingValue = "true")
  public AspectPayloadValidator structuredPropertyPrivilegeConstraintsValidator() {
    return new StructuredPropertyPrivilegeConstraintsValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(StructuredPropertyPrivilegeConstraintsValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of(
                        "UPSERT",
                        "UPDATE",
                        "CREATE",
                        "CREATE_ENTITY",
                        "RESTATE",
                        "PATCH",
                        "DELETE"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.domainWrite.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator domainWriteAuthorizationValidator() {
    return new DomainWriteAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DomainWriteAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(DOMAINS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.dataPlatformInstance.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator dataPlatformInstanceWriteAuthorizationValidator() {
    return new DataPlatformInstanceWriteAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DataPlatformInstanceWriteAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(DATA_PLATFORM_INSTANCE_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.domainProperties.parent.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator domainPropertiesParentValidator() {
    return new DomainPropertiesParentValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DomainPropertiesParentValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DOMAIN_ENTITY_NAME)
                            .aspectName(DOMAIN_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.corpUserCredentials.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator corpUserCredentialsAuthorizationValidator() {
    return new CorpUserCredentialsAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(CorpUserCredentialsAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of(
                        "UPSERT",
                        "UPDATE",
                        "CREATE",
                        "CREATE_ENTITY",
                        "RESTATE",
                        "PATCH",
                        "DELETE"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CORP_USER_ENTITY_NAME)
                            .aspectName(CORP_USER_CREDENTIALS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.logicalParent.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator logicalParentAuthorizationValidator() {
    return new LogicalParentAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(LogicalParentAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(LOGICAL_PARENT_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.assertion.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator assertionAuthorizationValidator(
      @Value(
              "${metadataChangeProposal.validation.aspectAuthorization.assertion.maxFutureSkewSeconds:300}")
          final long maxFutureSkewSeconds) {
    return new AssertionAuthorizationValidator()
        .setMaxFutureSkew(Duration.ofSeconds(maxFutureSkewSeconds))
        .setConfig(
            AspectPluginConfig.builder()
                .className(AssertionAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(AUTH_CHANGE_TYPE_OPERATIONS)
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ASSERTION_ENTITY_NAME)
                            .aspectName(ASSERTION_KEY_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ASSERTION_ENTITY_NAME)
                            .aspectName(ASSERTION_INFO_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ASSERTION_ENTITY_NAME)
                            .aspectName(ASSERTION_RUN_EVENT_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ASSERTION_ENTITY_NAME)
                            .aspectName(ASSERTION_RUN_SUMMARY_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ASSERTION_ENTITY_NAME)
                            .aspectName(STATUS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.assetSettings.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator assetSettingsAuthorizationValidator() {
    return new AssetSettingsAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(AssetSettingsAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(ASSET_SETTINGS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.formAssignment.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator formAssignmentAuthorizationValidator() {
    return new FormAssignmentAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(FormAssignmentAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(FORMS_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(FORM_ENTITY_NAME)
                            .aspectName(DYNAMIC_FORM_ASSIGNMENT_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.logicalParent.platformValidation.enabled",
      havingValue = "true",
      matchIfMissing = false)
  public AspectPayloadValidator logicalParentPlatformValidator() {
    return new LogicalParentPlatformValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(LogicalParentPlatformValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(LOGICAL_PARENT_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.dataProductProperties.parent.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator dataProductPropertiesParentValidator() {
    return new DataProductPropertiesParentValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DataProductPropertiesParentValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATA_PRODUCT_ENTITY_NAME)
                            .aspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.dataProduct.deleteProtection.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator dataProductDeleteValidator() {
    return new DataProductDeleteValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DataProductDeleteValidator.class.getName())
                .enabled(true)
                // RESTATE is left out so restoring a backup in any order is not blocked.
                .supportedOperations(List.of("DELETE", "UPSERT", "CREATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATA_PRODUCT_ENTITY_NAME)
                            .aspectName(DATA_PRODUCT_KEY_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATA_PRODUCT_ENTITY_NAME)
                            .aspectName(STATUS_ASPECT_NAME)
                            .build()))
                .build());
  }

  /** Checks env / origin values on new uses, in every FabricTypeName field of the registry. */
  @Bean
  public AspectPayloadValidator fabricTypeValidator(
      @Qualifier("entityRegistry") EntityRegistry entityRegistry,
      ConfigurationProvider configurationProvider) {
    return FabricTypeValidator.create(
        entityRegistry, () -> configurationProvider.getFeatureFlags().isCustomFabricTypesEnabled());
  }

  @Bean
  public AspectPayloadValidator customFabricTypeKeyValidator(
      ConfigurationProvider configurationProvider) {
    return new CustomFabricTypeKeyValidator()
        .setCustomTypesEnabled(
            () -> configurationProvider.getFeatureFlags().isCustomFabricTypesEnabled())
        .setConfig(
            AspectPluginConfig.builder()
                .className(CustomFabricTypeKeyValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CUSTOM_FABRIC_TYPE_ENTITY_NAME)
                            .aspectName(CUSTOM_FABRIC_TYPE_KEY_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator customFabricTypeDeleteValidator(
      @Qualifier("entityRegistry") EntityRegistry entityRegistry) {
    return new CustomFabricTypeDeleteValidator()
        .setFields(FabricTypeNameFields.discover(entityRegistry))
        .setConfig(
            AspectPluginConfig.builder()
                .className(CustomFabricTypeDeleteValidator.class.getName())
                .enabled(true)
                // RESTATE is left out so restoring a backup in any order is not blocked.
                .supportedOperations(List.of(DELETE, UPSERT, UPDATE, CREATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CUSTOM_FABRIC_TYPE_ENTITY_NAME)
                            .aspectName(CUSTOM_FABRIC_TYPE_KEY_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CUSTOM_FABRIC_TYPE_ENTITY_NAME)
                            .aspectName(STATUS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.dataProductMembership.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator dataProductMembershipAuthorizationValidator() {
    return new DataProductMembershipAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DataProductMembershipAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATA_PRODUCT_ENTITY_NAME)
                            .aspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator ModifyIngestionSourceAuthValidator() {
    return new ModifyIngestionSourceAuthValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(ModifyIngestionSourceAuthValidator.class.getName())
                .enabled(true)
                .supportedOperations(AUTH_CHANGE_TYPE_OPERATIONS)
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(INGESTION_SOURCE_ENTITY_NAME)
                            .aspectName(INGESTION_INFO_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator ExecuteIngestionAuthValidator() {
    return new ExecuteIngestionAuthValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(ExecuteIngestionAuthValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, UPSERT, PATCH, UPDATE, CREATE_ENTITY))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(EXECUTION_REQUEST_ENTITY_NAME)
                            .aspectName(EXECUTION_REQUEST_INPUT_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator createIfNotExistsValidator() {
    return new CreateIfNotExistsValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(CreateIfNotExistsValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build());
  }

  @Bean
  public AspectPayloadValidator conditionalWriteValidator() {
    return new ConditionalWriteValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(ConditionalWriteValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, DELETE, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build());
  }

  @Bean
  public MutationHook fieldPathMutator() {
    return new FieldPathMutator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(FieldPathMutator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, UPSERT, UPDATE, RESTATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(EDITABLE_SCHEMA_METADATA_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MutationHook assertionInfoMutator() {
    return new AssertionInfoMutator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(AssertionInfoMutator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, RESTATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ASSERTION_ENTITY_NAME)
                            .aspectName(ASSERTION_INFO_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MutationHook ownershipOwnerTypes() {
    return new OwnershipOwnerTypes()
        .setConfig(
            AspectPluginConfig.builder()
                .className(OwnershipOwnerTypes.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, RESTATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(OWNERSHIP_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MutationHook structuredPropertiesAssignmentMutator(
      @Nonnull ConfigurationProvider configurationProvider) {
    StructuredPropertiesConfiguration structuredPropertiesConfiguration =
        configurationProvider.getStructuredProperties();
    return new StructuredPropertiesAssignmentMutator()
        .setDropMissingPropertyValuesWithWarning(
            structuredPropertiesConfiguration != null
                && structuredPropertiesConfiguration.isDropMissingPropertyValuesWithWarning())
        .setConfig(
            AspectPluginConfig.builder()
                .className(StructuredPropertiesAssignmentMutator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator propertyDefinitionValidator(
      @Nullable StructuredPropertyMappingLookup structuredPropertyMappingLookup) {
    // Nullable: SqlSetup and other slim contexts load plugins without search factories.
    // PropertyDefinitionValidator already skips ES mapping checks when the lookup is absent.
    return new PropertyDefinitionValidator()
        .setStructuredPropertyMappingLookup(structuredPropertyMappingLookup)
        .setConfig(
            AspectPluginConfig.builder()
                .className(PropertyDefinitionValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(STRUCTURED_PROPERTY_ENTITY_NAME)
                            .aspectName(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(STRUCTURED_PROPERTY_ENTITY_NAME)
                            .aspectName(STRUCTURED_PROPERTY_KEY_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator structuredPropertiesValidator(
      @Nonnull ConfigurationProvider configurationProvider) {
    StructuredPropertiesConfiguration structuredPropertiesConfiguration =
        Objects.requireNonNull(
            configurationProvider.getStructuredProperties(),
            "structuredProperties configuration is required");
    int keywordMaxLength = structuredPropertiesConfiguration.getKeywordMaxLength();
    if (keywordMaxLength <= 0) {
      keywordMaxLength = ESUtils.KEYWORD_MAXLENGTH;
    }
    return new StructuredPropertiesValidator()
        .setDropMissingPropertyValuesWithWarning(
            structuredPropertiesConfiguration.isDropMissingPropertyValuesWithWarning())
        .setKeywordMaxLength(keywordMaxLength)
        .setDropOversizedKeywordValuesFromIndex(
            structuredPropertiesConfiguration.isDropOversizedKeywordValuesFromIndex())
        .setConfig(
            AspectPluginConfig.builder()
                .className(StructuredPropertiesValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH, DELETE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MCPSideEffect propertyDefinitionDeleteSideEffect(@Nullable MetricUtils metricUtils) {
    return new PropertyDefinitionDeleteSideEffect()
        .setMetricUtils(metricUtils)
        .setConfig(
            AspectPluginConfig.builder()
                .className(PropertyDefinitionDeleteSideEffect.class.getName())
                .enabled(true)
                .supportedOperations(List.of(DELETE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(STRUCTURED_PROPERTY_ENTITY_NAME)
                            .aspectName(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(STRUCTURED_PROPERTY_ENTITY_NAME)
                            .aspectName(STRUCTURED_PROPERTY_KEY_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MCPSideEffect relationshipTypeDeleteSideEffect() {
    return new RelationshipTypeDeleteSideEffect()
        .setConfig(
            AspectPluginConfig.builder()
                .className(RelationshipTypeDeleteSideEffect.class.getName())
                .enabled(true)
                .supportedOperations(List.of(UPSERT, UPDATE, PATCH, CREATE, CREATE_ENTITY, DELETE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(RELATIONSHIP_TYPE_ENTITY_NAME)
                            .aspectName(RELATIONSHIP_TYPE_KEY_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(RELATIONSHIP_TYPE_ENTITY_NAME)
                            .aspectName(STATUS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator relationshipTypeDeleteValidator() {
    return new RelationshipTypeDeleteValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(RelationshipTypeDeleteValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(DELETE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(RELATIONSHIP_TYPE_ENTITY_NAME)
                            .aspectName(RELATIONSHIP_TYPE_KEY_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public SearchTemplateLoader searchTemplateLoader(ConfigurationProvider configProvider) {
    SearchTemplateConfiguration templates = null;
    if (configProvider.getElasticSearch() != null
        && configProvider.getElasticSearch().getSearch() != null
        && configProvider.getElasticSearch().getSearch().getV3() != null) {
      templates = configProvider.getElasticSearch().getSearch().getV3().getTemplates();
    }
    if (templates == null) {
      throw new IllegalStateException(
          "elasticsearch.search.v3.templates is required; see application.yaml");
    }
    if (templates.isEnabled() && templates.getMaxLeafClauses() <= 0) {
      throw new IllegalArgumentException(
          "elasticsearch.search.v3.templates.maxLeafClauses must be positive when templates are enabled");
    }
    SearchTemplateSource source =
        templates.getSource() == null ? SearchTemplateSource.STORAGE : templates.getSource();
    return new SearchTemplateLoader(
        configProvider.getCache().getPrimary().getTtlSeconds(),
        source,
        null,
        templates.getMaxParentDepth(),
        templates.getCacheMaximumSize(),
        templates.getMaxRoutes(),
        templates.getMaxRoutePatternLength());
  }

  @Bean
  public AspectPayloadValidator searchTemplateValidator(
      SearchTemplateLoader searchTemplateLoader,
      ConfigurationProvider configProvider,
      @Qualifier("entityRegistry") EntityRegistry entityRegistry,
      ObjectProvider<SearchTemplateComponentRegistry> searchTemplateComponentRegistry) {
    SearchConfiguration searchConfiguration =
        configProvider.getElasticSearch() == null
                || configProvider.getElasticSearch().getSearch() == null
            ? new SearchConfiguration()
            : configProvider.getElasticSearch().getSearch();
    return new SearchTemplateValidator(
            searchTemplateLoader,
            searchConfiguration,
            entityRegistry.getEntitySpecs().values(),
            searchTemplateComponentRegistry.getIfAvailable(SearchTemplateComponentRegistry::empty))
        .setConfig(
            AspectPluginConfig.builder()
                .className(SearchTemplateValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of(CREATE, CREATE_ENTITY, DELETE, UPDATE, UPSERT, PATCH, RESTATE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(SEARCH_TEMPLATE_ENTITY_NAME)
                            .aspectName(ALL)
                            .build()))
                .build());
  }

  /**
   * The search template a View names: a global View only a system or global template, a personal
   * View also a personal template its creator owns. Checked on the resulting View on every API. It
   * also receives template writes and deletes, so a View is checked against a template changed in
   * the same batch.
   */
  @Bean
  @ConditionalOnProperty(
      name = "metadataChangeProposal.validation.aspectAuthorization.viewSearchTemplate.enabled",
      havingValue = "true",
      matchIfMissing = true)
  public AspectPayloadValidator dataHubViewSearchTemplateValidator() {
    return new DataHubViewSearchTemplateValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DataHubViewSearchTemplateValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of(CREATE, CREATE_ENTITY, DELETE, UPDATE, UPSERT, PATCH, RESTATE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATAHUB_VIEW_ENTITY_NAME)
                            .aspectName(DATAHUB_VIEW_INFO_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(SEARCH_TEMPLATE_ENTITY_NAME)
                            .aspectName(ALL)
                            .build()))
                .build());
  }

  @Bean
  public MutationHook searchTemplateStampHook() {
    return new SearchTemplateStampHook()
        .setConfig(
            AspectPluginConfig.builder()
                .className(SearchTemplateStampHook.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPDATE, UPSERT, PATCH, RESTATE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(SEARCH_TEMPLATE_ENTITY_NAME)
                            .aspectName(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator systemPolicyValidator(ConfigurationProvider configProvider) {
    PoliciesConfiguration policiesConfiguration = configProvider.getDatahub().getPolicies();
    Set<Urn> policyUrns = null;
    if (StringUtils.isNotBlank(policiesConfiguration.getSystemPolicyUrnList())) {
      List<String> urnStrings = List.of(policiesConfiguration.getSystemPolicyUrnList().split(","));
      policyUrns = urnStrings.stream().map(UrnUtils::getUrn).collect(Collectors.toSet());
    }
    return new SystemPolicyValidator()
        .setSystemPolicyUrns(policyUrns)
        .setConfig(
            AspectPluginConfig.builder()
                .className(SystemPolicyValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(DELETE, UPDATE, UPSERT, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(POLICY_ENTITY_NAME)
                            .aspectName(ALL)
                            .build()))
                .build());
  }

  @Bean
  @ConditionalOnMissingBean(SemanticProfileRegistry.class)
  public SemanticProfileRegistry semanticProfileRegistry(ConfigurationProvider configProvider) {
    return new ConfiguredSemanticProfileRegistry(semanticSearch(configProvider));
  }

  /**
   * The one vector rule. The write validator, the side effect and the Search V3 index writer all
   * take this bean, so SQL and the index accept the same vectors.
   */
  @Bean
  @ConditionalOnMissingBean(SemanticVectorGate.class)
  public SemanticVectorGate semanticVectorGate(ConfigurationProvider configProvider) {
    return SemanticVectorGate.from(semanticSearch(configProvider));
  }

  @Bean
  @ConditionalOnMissingBean(SemanticProfileEligibility.class)
  public SemanticProfileEligibility semanticProfileEligibility() {
    return new AlwaysEligible();
  }

  @Bean
  public MutationHook semanticRefreshMarkerHook(SemanticProfileRegistry registry) {
    return new SemanticRefreshMarkerHook()
        .setRegistry(registry)
        .setConfig(
            AspectPluginConfig.builder()
                .className(SemanticRefreshMarkerHook.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH, DELETE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(SEMANTIC_CONTENT_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MCPSideEffect semanticRefreshSideEffect(
      SemanticProfileRegistry registry,
      SemanticVectorGate gate,
      ConfigurationProvider configProvider) {
    List<AspectPluginConfig.EntityAspectName> supported = new ArrayList<>();
    for (String aspect : semanticSourceAspects(semanticSearch(configProvider))) {
      supported.add(
          AspectPluginConfig.EntityAspectName.builder().entityName(ALL).aspectName(aspect).build());
    }
    return new SemanticRefreshSideEffect()
        .setRegistry(registry)
        .setGate(searchV3Enabled(configProvider) ? gate : null)
        .setConfig(
            AspectPluginConfig.builder()
                .className(SemanticRefreshSideEffect.class.getName())
                .enabled(!supported.isEmpty())
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH, DELETE))
                .supportedEntityAspectNames(supported)
                .build());
  }

  /**
   * Every aspect any binding triggers on, matching {@link ConfiguredSemanticProfileRegistry}, which
   * always keeps a {@code documentText} binding. Included-only aspects never move the marker, so
   * they are not watched. {@code semanticContent} is excluded so the side effect never reacts to
   * its own patch.
   */
  @Nonnull
  static Set<String> semanticSourceAspects(@Nullable SemanticSearchConfiguration semanticSearch) {
    Map<String, SemanticBindingConfig> bindings =
        semanticSearch != null
                && semanticSearch.getProfiles() != null
                && semanticSearch.getProfiles().getBindings() != null
            ? semanticSearch.getProfiles().getBindings()
            : SemanticProfilesConfiguration.defaultBindings();
    Stream<String> triggered =
        bindings.values().stream()
            .filter(Objects::nonNull)
            .filter(b -> b.getTriggers() != null)
            .flatMap(b -> b.getTriggers().keySet().stream());
    Stream<String> documentTextDefaults =
        bindings.containsKey(SemanticProfilesConfiguration.DOCUMENT_TEXT_BINDING)
            ? Stream.empty()
            : SemanticProfilesConfiguration.defaultDocumentTextTriggers().keySet().stream();
    return Stream.concat(triggered, documentTextDefaults)
        .filter(aspect -> !SEMANTIC_CONTENT_ASPECT_NAME.equals(aspect))
        .collect(Collectors.toCollection(LinkedHashSet::new));
  }

  @Bean
  public AspectPayloadValidator semanticContentProfileWriteValidator(
      SemanticProfileRegistry registry,
      SemanticVectorGate gate,
      ConfigurationProvider configProvider) {
    return new SemanticContentProfileWriteValidator()
        .setRegistry(registry)
        .setGate(gate)
        .setRequireConfiguredProfiles(searchV3Enabled(configProvider))
        .setConfig(
            AspectPluginConfig.builder()
                .className(SemanticContentProfileWriteValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH, DELETE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(SEMANTIC_CONTENT_ASPECT_NAME)
                            .build()))
                .build());
  }

  private static boolean searchV3Enabled(ConfigurationProvider configProvider) {
    return configProvider.getElasticSearch() != null
        && configProvider.getElasticSearch().getEntityIndex() != null
        && configProvider.getElasticSearch().getEntityIndex().getV3() != null
        && configProvider.getElasticSearch().getEntityIndex().getV3().isEnabled();
  }

  @Nullable
  private static SemanticSearchConfiguration semanticSearch(ConfigurationProvider configProvider) {
    if (configProvider.getElasticSearch() == null
        || configProvider.getElasticSearch().getEntityIndex() == null) {
      return null;
    }
    return configProvider.getElasticSearch().getEntityIndex().getSemanticSearch();
  }

  @Bean
  public MutationHook lifecycleStageTransitionHook() {
    return new LifecycleStageTransitionHook()
        .setConfig(
            AspectPluginConfig.builder()
                .className(LifecycleStageTransitionHook.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName("*")
                            .aspectName(STATUS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public MutationHook domainsSyncMutationHook() {
    return new DomainsSyncMutationHook()
        .setConfig(
            AspectPluginConfig.builder()
                .className(DomainsSyncMutationHook.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, RESTATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(ALL)
                            .aspectName(DOMAINS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator lifecycleStageValidator() {
    return new LifecycleStageValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(LifecycleStageValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName("*")
                            .aspectName(STATUS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator policyFieldTypeValidator() {
    return new PolicyFieldTypeValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(PolicyFieldTypeValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(POLICY_ENTITY_NAME)
                            .aspectName(DATAHUB_POLICY_INFO_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator mcpSettingsValidator() {
    return new McpSettingsValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(McpSettingsValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH, RESTATE))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(GLOBAL_SETTINGS_ENTITY_NAME)
                            .aspectName(GLOBAL_SETTINGS_INFO_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator logicalParentFieldPathValidator() {
    return new LogicalParentFieldPathValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(LogicalParentFieldPathValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(SCHEMA_FIELD_ENTITY_NAME)
                            .aspectName(LOGICAL_PARENT_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator upstreamMetricsAuthorizationValidator() {
    return new UpstreamMetricsAuthorizationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(UpstreamMetricsAuthorizationValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CHART_ENTITY_NAME)
                            .aspectName(UPSTREAM_METRICS_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DASHBOARD_ENTITY_NAME)
                            .aspectName(UPSTREAM_METRICS_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATASET_ENTITY_NAME)
                            .aspectName(UPSTREAM_METRICS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator upstreamMetricsValidator() {
    return new UpstreamMetricsValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(UpstreamMetricsValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(CHART_ENTITY_NAME)
                            .aspectName(UPSTREAM_METRICS_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DASHBOARD_ENTITY_NAME)
                            .aspectName(UPSTREAM_METRICS_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATASET_ENTITY_NAME)
                            .aspectName(UPSTREAM_METRICS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator repositoryLineageDestinationValidator() {
    return new RepositoryLineageDestinationValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(RepositoryLineageDestinationValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATA_JOB_ENTITY_NAME)
                            .aspectName(REPOSITORY_LINEAGE_ASPECT_NAME)
                            .build(),
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(DATA_FLOW_ENTITY_NAME)
                            .aspectName(REPOSITORY_LINEAGE_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public AspectPayloadValidator metricUpstreamsValidator() {
    return new MetricUpstreamsValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(MetricUpstreamsValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(METRIC_ENTITY_NAME)
                            .aspectName(METRIC_UPSTREAMS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Bean
  public com.linkedin.metadata.aspect.SystemAspectValidator aspectSizePayloadValidator(
      ConfigurationProvider configProvider,
      @Nullable com.linkedin.metadata.utils.metrics.MetricUtils metricUtils) {
    AspectSizeValidationConfiguration config =
        configProvider.getDatahub().getValidation().getAspectSize();
    AspectSizePayloadValidator validator = new AspectSizePayloadValidator(config, metricUtils);
    log.info(
        "Initialized AspectSizePayloadValidator with config: prePatch={}, postPatch={}",
        config.getPrePatch(),
        config.getPostPatch());
    return validator;
  }

  @Bean
  public AspectPayloadValidator serviceDefinitionLargeStringValidator() {
    return new ServiceDefinitionLargeStringValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(ServiceDefinitionLargeStringValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of(CREATE, CREATE_ENTITY, UPSERT, UPDATE, PATCH))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(SERVICE_ENTITY_NAME)
                            .aspectName(SERVICE_DEFINITION_ASPECT_NAME)
                            .build()))
                .build());
  }

  /** Enabled only with version snapshots on; once on, the flag is never turned off. */
  @Bean
  public MutationHook versionSnapshotMarkerMutator(ConfigurationProvider configurationProvider) {
    return new VersionSnapshotMarkerMutator()
        .setConfig(
            VersionSnapshotMarkerMutator.config(
                configurationProvider.getFeatureFlags().isEntitySnapshotting()));
  }
}
