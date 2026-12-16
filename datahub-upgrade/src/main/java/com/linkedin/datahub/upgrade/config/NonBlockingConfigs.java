package com.linkedin.datahub.upgrade.config;

import com.linkedin.datahub.upgrade.conditions.SystemUpdateCondition;
import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.datahub.upgrade.system.aliases.BackfillDatasetAliases;
import com.linkedin.datahub.upgrade.system.assertions.GenerateAssertionEntityField;
import com.linkedin.datahub.upgrade.system.assertions.GenerateAssertionFieldPath;
import com.linkedin.datahub.upgrade.system.assertions.MigrateAssertionNoteToAspect;
import com.linkedin.datahub.upgrade.system.browsepaths.BackfillBrowsePathsV2;
import com.linkedin.datahub.upgrade.system.browsepaths.BackfillIcebergBrowsePathsV2;
import com.linkedin.datahub.upgrade.system.dataplatforminstances.IngestDataPlatformInstances;
import com.linkedin.datahub.upgrade.system.dataplatforms.IndexDataPlatforms;
import com.linkedin.datahub.upgrade.system.dataprocessinstances.BackfillDataProcessInstances;
import com.linkedin.datahub.upgrade.system.dataproducts.ResyncDataProductAssets;
import com.linkedin.datahub.upgrade.system.documents.DeleteOrphanedDocumentChildren;
import com.linkedin.datahub.upgrade.system.entities.RemoveQueryEdges;
import com.linkedin.datahub.upgrade.system.entityconsistency.FixEntityConsistency;
import com.linkedin.datahub.upgrade.system.homepagelinks.MigrateHomePageLinks;
import com.linkedin.datahub.upgrade.system.ingestion.BackfillIngestionSourceInfoIndices;
import com.linkedin.datahub.upgrade.system.ingestion.BackfillIngestionSourceRunEvents;
import com.linkedin.datahub.upgrade.system.ingestion.IngestEntityTypes;
import com.linkedin.datahub.upgrade.system.kafka.KafkaNonBlockingSetup;
import com.linkedin.datahub.upgrade.system.lifecycle.AddDataContractToLifecycleStages;
import com.linkedin.datahub.upgrade.system.migrations.MigrateAspects;
import com.linkedin.datahub.upgrade.system.policyfields.BackfillPolicyFields;
import com.linkedin.datahub.upgrade.system.policyprivileges.BackfillViewAllQueriesPrivilege;
import com.linkedin.datahub.upgrade.system.policyprivileges.BackfillViewEntityQueriesPrivilege;
import com.linkedin.datahub.upgrade.system.restoreindices.RestoreDbtSiblingsIndices;
import com.linkedin.datahub.upgrade.system.restoreindices.columnlineage.RestoreColumnLineageIndices;
import com.linkedin.datahub.upgrade.system.restoreindices.forminfo.RestoreFormInfoIndices;
import com.linkedin.datahub.upgrade.system.restoreindices.glossary.RestoreGlossaryIndices;
import com.linkedin.datahub.upgrade.system.retention.IngestRetentionPolicies;
import com.linkedin.datahub.upgrade.system.schemafield.GenerateSchemaFieldsFromSchemaMetadata;
import com.linkedin.datahub.upgrade.system.schemafield.MigrateSchemaFieldDocIds;
import com.linkedin.datahub.upgrade.system.versioning.RepairVersionSetLatest;
import com.linkedin.gms.factory.aws.AwsClientFactory;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.search.BaseElasticSearchComponentsFactory;
import com.linkedin.metadata.aspect.consistency.ConsistencyService;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.config.messaging.KafkaMessagingEnabledCondition;
import com.linkedin.metadata.config.search.BulkDeleteConfiguration;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.AspectMigrationsDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.RetentionService;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.search.elasticsearch.update.ESWriteDAO;
import com.linkedin.metadata.service.DocumentService;
import com.linkedin.metadata.version.GitVersion;
import io.datahubproject.metadata.context.OperationContext;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.context.annotation.Import;

@Slf4j
@Configuration
@Conditional(SystemUpdateCondition.NonBlockingSystemUpdateCondition.class)
// kafkaSetupNonBlocking steps build admin clients, which under MSK IAM need the shared AWS
// credentials.
@Import(AwsClientFactory.class)
public class NonBlockingConfigs {

  @Bean
  public NonBlockingSystemUpgrade removeQueryEdges(
      final OperationContext opContext,
      final ConfigurationProvider configurationProvider,
      EntityService<?> entityService,
      ESWriteDAO esWriteDao,
      final GraphService graphService,
      @Value("${systemUpdate.removeQueryEdges.enabled}") final boolean enabled,
      @Value("${systemUpdate.removeQueryEdges.numRetries}") final int numRetries) {
    BulkDeleteConfiguration override =
        configurationProvider.getElasticSearch().getBulkDelete().toBuilder()
            .numRetries(numRetries)
            .build();
    // The step deletes edges from the Elasticsearch graph index, which only holds the graph when
    // the graph service is on Elasticsearch (not, for example, on Neo4j).
    // Gate on the concrete class: the step hard-codes the ES graph index name and ESWriteDAO.
    final boolean graphOnElasticsearch = graphService instanceof ElasticSearchGraphService;
    if (enabled && !graphOnElasticsearch) {
      log.info(
          "RemoveQueryEdges disabled: graph service {} is not on Elasticsearch; query edges stay"
              + " in the configured graph store",
          graphService.getClass().getSimpleName());
    }
    return new RemoveQueryEdges(
        opContext, entityService, esWriteDao, enabled && graphOnElasticsearch, override);
  }

  @Bean
  public NonBlockingSystemUpgrade deleteOrphanedDocumentChildren(
      final OperationContext opContext,
      EntityService<?> entityService,
      SearchService searchService,
      DocumentService documentService,
      @Value("${systemUpdate.deleteOrphanedDocumentChildren.enabled}") final boolean enabled,
      @Value("${systemUpdate.deleteOrphanedDocumentChildren.reprocess.enabled}")
          final boolean reprocessEnabled,
      @Value("${systemUpdate.deleteOrphanedDocumentChildren.batchSize}") final Integer batchSize) {
    return new DeleteOrphanedDocumentChildren(
        opContext,
        entityService,
        searchService,
        documentService,
        enabled,
        reprocessEnabled,
        batchSize);
  }

  @Bean
  public NonBlockingSystemUpgrade addDataContractToLifecycleStages(
      final OperationContext opContext,
      EntityService<?> entityService,
      @Value("${systemUpdate.lifecycleStagesDataContracts.enabled}") final boolean enabled,
      @Value("${systemUpdate.lifecycleStagesDataContracts.reprocess.enabled}")
          final boolean reprocessEnabled) {
    return new AddDataContractToLifecycleStages(
        opContext, entityService, enabled, reprocessEnabled);
  }

  @Bean
  public NonBlockingSystemUpgrade backfillBrowsePathsV2(
      final OperationContext opContext,
      EntityService<?> entityService,
      SearchService searchService,
      @Value("${systemUpdate.browsePathsV2.enabled}") final boolean enabled,
      @Value("${systemUpdate.browsePathsV2.reprocess.enabled}") final boolean reprocessEnabled,
      @Value("${systemUpdate.browsePathsV2.batchSize}") final Integer batchSize) {
    return new BackfillBrowsePathsV2(
        opContext, entityService, searchService, enabled, reprocessEnabled, batchSize);
  }

  @Bean
  public NonBlockingSystemUpgrade resyncDataProductAssets(
      final OperationContext opContext,
      EntityService<?> entityService,
      AspectDao aspectDao,
      @Value("${systemUpdate.dataProductAssets.enabled}") final boolean enabled,
      @Value("${systemUpdate.dataProductAssets.batchSize}") final Integer batchSize,
      @Value("${systemUpdate.dataProductAssets.delayMs}") final Integer delayMs,
      @Value("${systemUpdate.dataProductAssets.limit}") final Integer limit,
      @Value("${systemUpdate.dataProductAssets.reprocess.enabled}")
          final boolean reprocessEnabled) {
    return new ResyncDataProductAssets(
        opContext, entityService, aspectDao, enabled, batchSize, delayMs, limit, reprocessEnabled);
  }

  @Bean
  public NonBlockingSystemUpgrade backfillIcebergBrowsePathsV2(
      final OperationContext opContext,
      EntityService<?> entityService,
      SearchService searchService,
      @Value("${systemUpdate.browsePathsV2Iceberg.enabled}") final boolean enabled,
      @Value("${systemUpdate.browsePathsV2Iceberg.batchSize}") final Integer batchSize) {
    return new BackfillIcebergBrowsePathsV2(
        opContext, entityService, searchService, enabled, batchSize);
  }

  @Bean
  public NonBlockingSystemUpgrade backfillProcessInstancesHasRunEvents(
      final OperationContext opContext,
      EntityService<?> entityService,
      ElasticSearchService elasticSearchService,
      @Value("${systemUpdate.processInstanceHasRunEvents.enabled}") final boolean enabled,
      @Value("${systemUpdate.processInstanceHasRunEvents.reprocess.enabled}")
          boolean reprocessEnabled,
      @Value("${systemUpdate.processInstanceHasRunEvents.batchSize}") final Integer batchSize,
      @Value("${systemUpdate.processInstanceHasRunEvents.delayMs}") final Integer delayMs,
      @Value("${systemUpdate.processInstanceHasRunEvents.totalDays}") Integer totalDays,
      @Value("${systemUpdate.processInstanceHasRunEvents.windowDays}") Integer windowDays) {
    return new BackfillDataProcessInstances(
        opContext,
        entityService,
        elasticSearchService,
        enabled,
        reprocessEnabled,
        batchSize,
        delayMs,
        totalDays,
        windowDays);
  }

  @Bean
  public NonBlockingSystemUpgrade backfillIngestionSourceInfoIndices(
      final OperationContext opContext,
      final EntityService<?> entityService,
      final AspectDao aspectDao,
      @Value("${systemUpdate.ingestionIndices.enabled}") final boolean enabled,
      @Value("${systemUpdate.ingestionIndices.batchSize}") final Integer batchSize,
      @Value("${systemUpdate.ingestionIndices.delayMs}") final Integer delayMs,
      @Value("${systemUpdate.ingestionIndices.limit}") final Integer limit) {
    return new BackfillIngestionSourceInfoIndices(
        opContext, entityService, aspectDao, enabled, batchSize, delayMs, limit);
  }

  @Bean
  public NonBlockingSystemUpgrade backfillIngestionSourceRunEvents(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      final SearchService searchService,
      @Qualifier("entitySearchService") final EntitySearchService entitySearchService,
      @Value("${systemUpdate.ingestionSourceRunEvents.enabled}") final boolean enabled,
      @Value("${systemUpdate.ingestionSourceRunEvents.reprocess.enabled}")
          final boolean reprocessEnabled,
      @Value("${systemUpdate.ingestionSourceRunEvents.batchSize}") final Integer batchSize) {
    return new BackfillIngestionSourceRunEvents(
        opContext,
        entityService,
        searchService,
        entitySearchService,
        enabled,
        reprocessEnabled,
        batchSize);
  }

  @Bean
  public BackfillPolicyFields backfillPolicyFields(
      final OperationContext opContext,
      EntityService<?> entityService,
      SearchService searchService,
      @Value("${systemUpdate.policyFields.enabled}") final boolean enabled,
      @Value("${systemUpdate.policyFields.reprocess.enabled}") final boolean reprocessEnabled,
      @Value("${systemUpdate.policyFields.batchSize}") final Integer batchSize) {
    return new BackfillPolicyFields(
        opContext, entityService, searchService, enabled, reprocessEnabled, batchSize);
  }

  @Bean
  public BackfillViewEntityQueriesPrivilege backfillViewEntityQueriesPrivilege(
      final OperationContext opContext,
      EntityService<?> entityService,
      SearchService searchService,
      @Value("${systemUpdate.viewEntityQueriesPrivilege.enabled}") final boolean enabled,
      @Value("${systemUpdate.viewEntityQueriesPrivilege.reprocess.enabled}")
          final boolean reprocessEnabled,
      @Value("${systemUpdate.viewEntityQueriesPrivilege.batchSize}") final Integer batchSize) {
    return new BackfillViewEntityQueriesPrivilege(
        opContext, entityService, searchService, enabled, reprocessEnabled, batchSize);
  }

  @Bean
  public BackfillViewAllQueriesPrivilege backfillViewAllQueriesPrivilege(
      final OperationContext opContext,
      EntityService<?> entityService,
      SearchService searchService,
      @Value("${systemUpdate.viewAllQueriesPrivilege.enabled}") final boolean enabled,
      @Value("${systemUpdate.viewAllQueriesPrivilege.reprocess.enabled}")
          final boolean reprocessEnabled,
      @Value("${systemUpdate.viewAllQueriesPrivilege.batchSize}") final Integer batchSize) {
    return new BackfillViewAllQueriesPrivilege(
        opContext, entityService, searchService, enabled, reprocessEnabled, batchSize);
  }

  @Bean
  public NonBlockingSystemUpgrade backfillDatasetAliases(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      final SearchService searchService,
      @Value("${systemUpdate.datasetAliases.enabled}") final boolean enabled,
      @Value("${systemUpdate.datasetAliases.batchSize}") final Integer batchSize,
      @Value("${systemUpdate.datasetAliases.delayMs}") final Integer delayMs,
      // SYSTEM_UPDATE_DATASET_ALIASES_REPROCESS (not ..._REPROCESS_ENABLED)
      @Value("${systemUpdate.datasetAliases.reprocess.enabled}") final boolean reprocessEnabled) {
    return new BackfillDatasetAliases(
        opContext, entityService, searchService, enabled, batchSize, delayMs, reprocessEnabled);
  }

  @Bean
  public NonBlockingSystemUpgrade repairVersionSetLatest(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      final AspectDao aspectDao,
      // BOOTSTRAP_SYSTEM_UPDATE_VERSION_SET_LATEST_ENABLED
      @Value("${systemUpdate.versionSetLatest.enabled}") final boolean enabled,
      // BOOTSTRAP_SYSTEM_UPDATE_VERSION_SET_LATEST_BATCH_SIZE
      @Value("${systemUpdate.versionSetLatest.batchSize}") final Integer batchSize,
      // BOOTSTRAP_SYSTEM_UPDATE_VERSION_SET_LATEST_DELAY_MS
      @Value("${systemUpdate.versionSetLatest.delayMs}") final Integer delayMs,
      // BOOTSTRAP_SYSTEM_UPDATE_VERSION_SET_LATEST_LIMIT
      @Value("${systemUpdate.versionSetLatest.limit}") final Integer limit,
      // BOOTSTRAP_SYSTEM_UPDATE_VERSION_SET_LATEST_REPROCESS
      @Value("${systemUpdate.versionSetLatest.reprocess.enabled}") final boolean reprocessEnabled) {
    return new RepairVersionSetLatest(
        opContext, entityService, aspectDao, enabled, batchSize, delayMs, limit, reprocessEnabled);
  }

  @Bean
  public NonBlockingSystemUpgrade schemaFieldsFromSchemaMetadata(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      final AspectDao aspectDao,
      final ConfigurationProvider configurationProvider,
      // SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_ENABLED
      @Value("${systemUpdate.schemaFieldsFromSchemaMetadata.enabled}") final boolean enabled,
      // SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_BATCH_SIZE
      @Value("${systemUpdate.schemaFieldsFromSchemaMetadata.batchSize}") final Integer batchSize,
      // SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_DELAY_MS
      @Value("${systemUpdate.schemaFieldsFromSchemaMetadata.delayMs}") final Integer delayMs,
      // SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_LIMIT
      @Value("${systemUpdate.schemaFieldsFromSchemaMetadata.limit}") final Integer limit,
      // SYSTEM_UPDATE_SCHEMA_FIELDS_FROM_SCHEMA_METADATA_REPROCESS
      @Value("${systemUpdate.schemaFieldsFromSchemaMetadata.reprocess.enabled}")
          final boolean reprocessEnabled) {
    var schemaFieldSideEffects =
        configurationProvider.getMetadataChangeProposal().getSideEffects().getSchemaField();
    boolean domainEnabled =
        schemaFieldSideEffects != null && schemaFieldSideEffects.isDomainEnabled();
    boolean ownershipEnabled =
        schemaFieldSideEffects != null && schemaFieldSideEffects.isOwnershipEnabled();
    return new GenerateSchemaFieldsFromSchemaMetadata(
        opContext,
        entityService,
        aspectDao,
        enabled,
        batchSize,
        delayMs,
        limit,
        reprocessEnabled,
        domainEnabled,
        ownershipEnabled);
  }

  @Bean
  public NonBlockingSystemUpgrade generateAssertionEntityField(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      final AspectDao aspectDao,
      @Value("${systemUpdate.assertionEntityField.enabled}") final boolean enabled,
      @Value("${systemUpdate.assertionEntityField.batchSize}") final Integer batchSize,
      @Value("${systemUpdate.assertionEntityField.delayMs}") final Integer delayMs,
      @Value("${systemUpdate.assertionEntityField.limit}") final Integer limit) {
    return new GenerateAssertionEntityField(
        opContext, entityService, aspectDao, enabled, batchSize, delayMs, limit);
  }

  @Bean
  public NonBlockingSystemUpgrade migrateAssertionNoteToAspect(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      final AspectDao aspectDao,
      @Value("${systemUpdate.assertionNote.enabled}") final boolean enabled,
      @Value("${systemUpdate.assertionNote.batchSize}") final Integer batchSize,
      @Value("${systemUpdate.assertionNote.delayMs}") final Integer delayMs,
      @Value("${systemUpdate.assertionNote.limit}") final Integer limit) {
    return new MigrateAssertionNoteToAspect(
        opContext, entityService, aspectDao, enabled, batchSize, delayMs, limit);
  }

  @Bean
  public NonBlockingSystemUpgrade generateAssertionFieldPath(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      final AspectDao aspectDao,
      @Value("${systemUpdate.assertionFieldPath.enabled}") final boolean enabled,
      @Value("${systemUpdate.assertionFieldPath.batchSize}") final Integer batchSize,
      @Value("${systemUpdate.assertionFieldPath.delayMs}") final Integer delayMs,
      @Value("${systemUpdate.assertionFieldPath.limit}") final Integer limit) {
    return new GenerateAssertionFieldPath(
        opContext, entityService, aspectDao, enabled, batchSize, delayMs, limit);
  }

  @Bean
  public NonBlockingSystemUpgrade schemaFieldsDocIds(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      @Qualifier("baseElasticSearchComponents")
          final BaseElasticSearchComponentsFactory.BaseElasticSearchComponents components,
      final EntityService<?> entityService,
      // ELASTICSEARCH_INDEX_DOC_IDS_SCHEMA_FIELD_HASH_ID_ENABLED
      @Value("${elasticsearch.entityIndex.v2.docIds.schemaField.hashIdEnabled}")
          final boolean hashEnabled,
      // SYSTEM_UPDATE_SCHEMA_FIELDS_DOC_IDS_ENABLED
      @Value("${systemUpdate.schemaFieldsDocIds.enabled}") final boolean enabled,
      // SYSTEM_UPDATE_SCHEMA_FIELDS_DOC_IDS_BATCH_SIZE
      @Value("${systemUpdate.schemaFieldsDocIds.batchSize}") final Integer batchSize,
      // SYSTEM_UPDATE_SCHEMA_FIELDS_DOC_IDS_DELAY_MS
      @Value("${systemUpdate.schemaFieldsDocIds.delayMs}") final Integer delayMs,
      // SYSTEM_UPDATE_SCHEMA_FIELDS_DOC_IDS_LIMIT
      @Value("${systemUpdate.schemaFieldsDocIds.limit}") final Integer limit) {
    return new MigrateSchemaFieldDocIds(
        opContext, components, entityService, enabled && hashEnabled, batchSize, delayMs, limit);
  }

  @Autowired private OperationContext opContext;

  @Bean
  @Conditional(KafkaMessagingEnabledCondition.class)
  @DependsOn("defaultAwsCredentialsProvider")
  public NonBlockingSystemUpgrade kafkaSetupNonBlocking(
      final ConfigurationProvider configurationProvider, KafkaProperties properties) {
    return new KafkaNonBlockingSetup(opContext, configurationProvider.getKafka(), properties);
  }

  @Bean
  public NonBlockingSystemUpgrade fixEntityConsistency(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      @Qualifier("consistencyService") final ConsistencyService consistencyService,
      final ConfigurationProvider configurationProvider) {
    return new FixEntityConsistency(
        opContext,
        entityService,
        consistencyService,
        configurationProvider.getSystemUpdate().getEntityConsistency());
  }

  @Bean
  public NonBlockingSystemUpgrade ingestRetentionPolicies(
      @Qualifier("retentionService") final RetentionService<?> retentionService,
      @Qualifier("entityService") final EntityService<?> entityService,
      @Value("${entityService.retention.enabled}") final boolean enabled,
      @Value("${entityService.retention.applyOnBootstrap}") final boolean applyAfterIngest,
      @Value("${entityService.retention.applyOnPolicyChange}") final boolean applyOnPolicyChange,
      @Value("${entityService.retention.overwriteNonSystemPolicies}")
          final boolean overwriteNonSystemPolicies,
      @Value("${datahub.plugin.retention.path}") final String pluginPath) {
    return new IngestRetentionPolicies(
        retentionService,
        entityService,
        enabled,
        applyAfterIngest,
        applyOnPolicyChange,
        overwriteNonSystemPolicies,
        pluginPath);
  }

  @Bean
  public NonBlockingSystemUpgrade ingestEntityTypes(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      @Value("${systemUpdate.ingestEntityTypes.enabled}") final boolean enabled) {
    return new IngestEntityTypes(opContext, entityService, enabled);
  }

  @Bean
  public NonBlockingSystemUpgrade restoreColumnLineageIndices(
      @Qualifier("entityService") final EntityService<?> entityService,
      @Value("${systemUpdate.restoreColumnLineageIndices.enabled}") final boolean enabled) {
    return new RestoreColumnLineageIndices(entityService, enabled);
  }

  @Bean
  public NonBlockingSystemUpgrade restoreFormInfoIndices(
      @Qualifier("entityService") final EntityService<?> entityService,
      @Value("${systemUpdate.restoreFormInfoIndices.enabled}") final boolean enabled) {
    return new RestoreFormInfoIndices(entityService, enabled);
  }

  @Bean
  public NonBlockingSystemUpgrade restoreGlossaryIndices(
      @Qualifier("entityService") final EntityService<?> entityService,
      @Qualifier("entitySearchService") final EntitySearchService entitySearchService,
      @Value("${systemUpdate.restoreGlossaryIndices.enabled}") final boolean enabled) {
    return new RestoreGlossaryIndices(entityService, entitySearchService, enabled);
  }

  @Bean
  public NonBlockingSystemUpgrade ingestDataPlatformInstances(
      @Qualifier("entityService") final EntityService<?> entityService,
      @Qualifier("entityAspectDao") final AspectMigrationsDao migrationsDao,
      @Value("${systemUpdate.ingestDataPlatformInstances.enabled}") final boolean enabled) {
    return new IngestDataPlatformInstances(entityService, migrationsDao, enabled);
  }

  @Bean
  public NonBlockingSystemUpgrade indexDataPlatforms(
      @Qualifier("entityService") final EntityService<?> entityService,
      @Qualifier("entitySearchService") final EntitySearchService entitySearchService,
      @Value("${systemUpdate.indexDataPlatforms.enabled}") final boolean enabled) {
    return new IndexDataPlatforms(entityService, entitySearchService, enabled);
  }

  @Bean
  public NonBlockingSystemUpgrade migrateHomePageLinks(
      @Qualifier("entityService") final EntityService<?> entityService,
      @Qualifier("entitySearchService") final EntitySearchService entitySearchService,
      final ConfigurationProvider configurationProvider,
      @Value("${systemUpdate.migrateHomePageLinks.enabled}") final boolean enabled) {
    return new MigrateHomePageLinks(
        entityService,
        entitySearchService,
        enabled,
        configurationProvider.getFeatureFlags().isShowHomePageRedesign());
  }

  @Bean
  public NonBlockingSystemUpgrade migrateAspects(
      @Qualifier("systemOperationContext") final OperationContext opContext,
      final EntityService<?> entityService,
      final AspectDao aspectDao,
      final AspectMigrationMutatorChain aspectMigrationMutatorChain,
      final GitVersion gitVersion,
      @Qualifier("revision") final String revision,
      @Value("${systemUpdate.migrateAspects.enabled}") final boolean enabled,
      @Value("${systemUpdate.migrateAspects.batchSize}") final Integer batchSize,
      @Value("${systemUpdate.migrateAspects.delayMs}") final Integer delayMs,
      @Value("${systemUpdate.migrateAspects.limit}") final Integer limit) {
    String upgradeVersion = String.format("%s-%s", gitVersion.getVersion(), revision);
    return new MigrateAspects(
        opContext,
        entityService,
        aspectDao,
        aspectMigrationMutatorChain,
        upgradeVersion,
        enabled,
        batchSize,
        delayMs,
        limit);
  }

  @Bean
  public NonBlockingSystemUpgrade restoreDbtSiblingsIndices(
      @Qualifier("entityService") final EntityService<?> entityService,
      @Value("${systemUpdate.restoreDbtSiblingsIndices.enabled}") final boolean enabled) {
    return new RestoreDbtSiblingsIndices(entityService, enabled);
  }
}
