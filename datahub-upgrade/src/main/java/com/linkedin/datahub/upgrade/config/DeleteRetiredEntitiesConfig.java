package com.linkedin.datahub.upgrade.config;

import com.linkedin.datahub.upgrade.conditions.SystemUpdateCondition;
import com.linkedin.datahub.upgrade.kubernetes.KubernetesApiAccessor;
import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.datahub.upgrade.system.retired.AssertionRecordLookup;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredEntities;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredEntitiesLock;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredEntitiesStep;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredRecordsHandler;
import com.linkedin.datahub.upgrade.system.retired.EntityRetiredCleanupHistoryStore;
import com.linkedin.datahub.upgrade.system.retired.FormAssignmentReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookup.GraphIndexSearch;
import com.linkedin.datahub.upgrade.system.retired.IncidentRecordLookup;
import com.linkedin.datahub.upgrade.system.retired.MetadataTestReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.PolicyReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.RecordRetiredRelease;
import com.linkedin.datahub.upgrade.system.retired.RecordRetiredReleaseStep;
import com.linkedin.datahub.upgrade.system.retired.RetiredCleanupHistoryStore;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordLookup;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordStoreDeleter;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookupsCheck;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneCheck;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneKeys;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneSource;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.datahub.upgrade.system.retired.SavedViewReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.SchemaFieldRecordLookup;
import com.linkedin.datahub.upgrade.system.retired.VersionSetRecordLookup;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.aspect.consistency.fix.DeleteIndexDocumentsFix;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.EntityDocumentIdHasher;
import com.linkedin.metadata.service.IncidentService;
import com.linkedin.metadata.systemmetadata.ESSystemMetadataDAO;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.version.GitVersion;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;

/**
 * Wires the retired-entity cleanup. Checks and handlers are beans of type {@link
 * RetiredTombstoneCheck} and {@link RetiredTombstoneHandler}, run in {@code @Order}.
 */
@Slf4j
@Configuration
@Conditional(SystemUpdateCondition.NonBlockingSystemUpdateCondition.class)
public class DeleteRetiredEntitiesConfig {

  static final String SETTINGS = "systemUpdate.deleteRetiredEntities.";

  /**
   * A run that stops renewing its lock for this long is treated as gone; the next run takes over.
   */
  static final long LOCK_TTL_MS = TimeUnit.HOURS.toMillis(1);

  /**
   * The Deployments that may write retired names: GMS and the MCE and MAE consumers, by the chart's
   * labels. One that doesn't exist is skipped, except those in {@link
   * #REQUIRED_DEPLOYMENT_SELECTORS}.
   */
  static final List<String> DEPLOYMENT_SELECTORS =
      List.of(
          "app.kubernetes.io/name=datahub-gms",
          "app.kubernetes.io/name=datahub-mce-consumer",
          "app.kubernetes.io/name=datahub-mae-consumer");

  /**
   * The Deployments that must exist: GMS writes the retired names. If its labels differ from the
   * chart's, the check can't see its pods, so nothing is deleted.
   */
  static final List<String> REQUIRED_DEPLOYMENT_SELECTORS =
      List.of("app.kubernetes.io/name=datahub-gms");

  /** No name is retired until the entity registry records tombstones. */
  @Bean
  public RetiredTombstoneSource retiredTombstoneSource() {
    return List::of;
  }

  /**
   * Holds the deletes back until no pod of the previous version can still write a retired name.
   * First among the check beans, so it runs right after the pause list. A handler about to do
   * something that can't be undone calls {@link RolloutFinishedCheck#requireStillFinished} first.
   */
  @Bean
  @Order(Ordered.HIGHEST_PRECEDENCE)
  public RolloutFinishedCheck rolloutFinishedCheck(
      @Value("${systemUpdate.deleteRetiredEntities.rolloutWaitSeconds}")
          final long rolloutWaitSeconds,
      @Value("${systemUpdate.deleteRetiredEntities.inCombinedJob}") final boolean inCombinedJob,
      @Value("${systemUpdate.kubernetesScaleDown.rolloutPollSeconds}")
          final long rolloutPollSeconds,
      @Value("${systemUpdate.kubernetesScaleDown.rolloutProgressLogIntervalSeconds}")
          final long rolloutProgressLogIntervalSeconds,
      @Value("${kubernetes.serviceHost:}") final String kubernetesServiceHost) {
    // Out-of-range values can't make the check let anything through early: no wait still looks
    // once. Correct them rather than fail the whole job for a step that never fails it.
    final long waitSeconds = atLeast("rolloutWaitSeconds", rolloutWaitSeconds, 0, 0);
    return RolloutFinishedCheck.builder()
        .deploymentSelectors(DEPLOYMENT_SELECTORS)
        .requiredDeploymentSelectors(REQUIRED_DEPLOYMENT_SELECTORS)
        .waitMs(TimeUnit.SECONDS.toMillis(waitSeconds))
        // The same rollout polling as the scale-down's wait. At least a second, so a value the
        // scale-down would reject doesn't stop this job.
        .pollMs(TimeUnit.SECONDS.toMillis(Math.max(1, rolloutPollSeconds)))
        .progressLogIntervalMs(
            TimeUnit.SECONDS.toMillis(Math.max(1, rolloutProgressLogIntervalSeconds)))
        .inCombinedJob(inCombinedJob)
        .onKubernetes(kubernetesServiceHost != null && !kubernetesServiceHost.isBlank())
        // The check only lists Deployments and pods, so it needs none of the scale-down settings.
        .accessorSupplier(() -> KubernetesApiAccessor.createInCluster(null))
        .namespaceSupplier(KubernetesApiAccessor::getNamespaceFromEnvironment)
        .clock(System::currentTimeMillis)
        .sleeper(Thread::sleep)
        .build();
  }

  /**
   * Stops an entity-type tombstone while a policy names the type. First of the lookups, so a run
   * stopped by a policy still records what every other lookup found.
   */
  @Bean
  @Order(0)
  public PolicyReferenceLookup policyReferenceLookup(final AspectDao aspectDao) {
    return new PolicyReferenceLookup(aspectDao);
  }

  /**
   * Runs every {@link RetiredReferenceLookup} bean, in {@code @Order}, right after the rollout
   * check and before any handler: a reference found stops the tombstone before anything is written.
   */
  @Bean
  @Order(Ordered.HIGHEST_PRECEDENCE + 1)
  public RetiredReferenceLookupsCheck retiredReferenceLookupsCheck(
      final ObjectProvider<RetiredReferenceLookup> lookups) {
    return new RetiredReferenceLookupsCheck("referenceLookups", lookups.orderedStream().toList());
  }

  /** Leaves out the edges of the records the record lookups below decide. */
  @Bean
  public GraphEdgeReferenceLookup graphEdgeReferenceLookup(
      final GraphService graphService, final ObjectProvider<RetiredRecordLookup> recordLookups) {
    return new GraphEdgeReferenceLookup(
        graphIndexSearch(graphService),
        graphService instanceof Neo4jGraphService neo4jGraph ? neo4jGraph : null,
        recordLookups.orderedStream().toList());
  }

  /**
   * Deletes the records the record lookups below find, before the type's own data. First among the
   * handlers.
   */
  @Bean
  @Order(50)
  public DeleteRetiredRecordsHandler deleteRetiredRecordsHandler(
      final ObjectProvider<RetiredRecordLookup> recordLookups,
      final RolloutFinishedCheck rolloutFinishedCheck) {
    return new DeleteRetiredRecordsHandler(
        recordLookups.orderedStream().toList(), rolloutFinishedCheck);
  }

  // Records that exist only for entities of the type: one lookup per kind, each a Delete place.
  // Each record is deleted as the product's API deletes that kind, through the system entity
  // client, so its delete hooks run. Schema fields are the exception: their urn holds the urn of an
  // entity of the type, which the entity service refuses once the type is gone from the registry,
  // so they are deleted by urn from each store, with no hooks. @Order is the delete order:
  // incidents before the assertions whose delete hooks also touch them.

  /** Deletes schema fields of the type's entities by urn from each store. */
  @Bean
  public RetiredRecordStoreDeleter retiredRecordStoreDeleter(
      final AspectDao aspectDao,
      final TimeseriesAspectService timeseriesAspectService,
      @Qualifier("esSystemMetadataDAO") final ESSystemMetadataDAO esSystemMetadataDAO,
      final EntitySearchService entitySearchService,
      final GraphService graphService,
      final ObjectProvider<EntityDocumentIdHasher> entityDocumentIdHasher) {
    return new RetiredRecordStoreDeleter(
        aspectDao,
        timeseriesAspectService,
        new DeleteIndexDocumentsFix(
            esSystemMetadataDAO, entitySearchService, graphService, entityDocumentIdHasher));
  }

  @Bean
  @Order(1)
  public IncidentRecordLookup incidentRecordLookup(
      @Qualifier("searchService") final SearchService searchService,
      final GraphService graphService,
      final AspectDao aspectDao,
      @Qualifier("incidentService") final IncidentService incidentService) {
    return new IncidentRecordLookup(
        searchService, graphIndexSearch(graphService), aspectDao, incidentService::deleteIncident);
  }

  /** As the assertion delete mutation: the entity, then the references to it. */
  @Bean
  @Order(2)
  public AssertionRecordLookup assertionRecordLookup(
      @Qualifier("searchService") final SearchService searchService,
      final GraphService graphService,
      final AspectDao aspectDao,
      @Qualifier("systemEntityClient") final SystemEntityClient entityClient) {
    return new AssertionRecordLookup(
        searchService,
        graphIndexSearch(graphService),
        aspectDao,
        (opContext, assertion) ->
            entityClient.deleteReferencesThenEntity(opContext, assertion).run());
  }

  @Bean
  @Order(3)
  public SchemaFieldRecordLookup schemaFieldRecordLookup(
      @Qualifier("searchService") final SearchService searchService,
      final RetiredRecordStoreDeleter retiredRecordStoreDeleter) {
    return new SchemaFieldRecordLookup(searchService, retiredRecordStoreDeleter);
  }

  /** The product deletes a version set with its last version's unlink, the entity alone. */
  @Bean
  @Order(4)
  public VersionSetRecordLookup versionSetRecordLookup(
      @Qualifier("searchService") final SearchService searchService,
      @Qualifier("systemEntityClient") final SystemEntityClient entityClient) {
    return new VersionSetRecordLookup(searchService, entityClient::deleteEntity);
  }

  // Stored filters and type lists: one lookup per kind of record, each a Stop place. They read
  // primary storage as stored, so a normal read's removal of the retired type's urns hides nothing.

  @Bean
  public SavedViewReferenceLookup savedViewReferenceLookup(final AspectDao aspectDao) {
    return new SavedViewReferenceLookup(aspectDao);
  }

  @Bean
  public FormAssignmentReferenceLookup formAssignmentReferenceLookup(final AspectDao aspectDao) {
    return new FormAssignmentReferenceLookup(aspectDao);
  }

  @Bean
  public MetadataTestReferenceLookup metadataTestReferenceLookup(final AspectDao aspectDao) {
    return new MetadataTestReferenceLookup(aspectDao);
  }

  /** Where the cleanup keeps the releases this deployment ran and each tombstone's state. */
  @Bean
  public RetiredCleanupHistoryStore retiredCleanupHistoryStore(
      final EntityService<?> entityService) {
    return new EntityRetiredCleanupHistoryStore(entityService, System::currentTimeMillis);
  }

  /**
   * Records this deployment's release and tombstones at the start of the job, whether or not the
   * cleanup is on, so a later upgrade knows whether the release it came from had each tombstone.
   */
  @Bean
  public NonBlockingSystemUpgrade recordRetiredRelease(
      final RetiredCleanupHistoryStore retiredCleanupHistoryStore,
      final RetiredTombstoneSource retiredTombstoneSource,
      final GitVersion gitVersion) {
    return new RecordRetiredRelease(
        new RecordRetiredReleaseStep(
            retiredCleanupHistoryStore,
            retiredTombstoneSource,
            gitVersion.getVersion(),
            System::currentTimeMillis));
  }

  /**
   * The cleanup step. It runs whether or not the cleanup is on: when it is off, or a tombstone is
   * paused, it still saves the report for each tombstone it doesn't delete.
   */
  @Bean
  public NonBlockingSystemUpgrade deleteRetiredEntities(
      final EntityService<?> entityService,
      final RetiredTombstoneSource retiredTombstoneSource,
      final RetiredCleanupHistoryStore retiredCleanupHistoryStore,
      final GitVersion gitVersion,
      final ObjectProvider<RetiredTombstoneCheck> checks,
      final ObjectProvider<RetiredTombstoneHandler> handlers,
      final RolloutFinishedCheck rolloutFinishedCheck,
      @Value("${systemUpdate.deleteRetiredEntities.enabled}") final boolean enabled,
      @Value("${systemUpdate.deleteRetiredEntities.pausedTombstones}")
          final String pausedTombstones,
      @Value("${systemUpdate.deleteRetiredEntities.immediateDeleteTombstones}")
          final String immediateDeleteTombstones,
      @Value("${systemUpdate.deleteRetiredEntities.forceRescanTombstones}")
          final String forceRescanTombstones) {
    final DeleteRetiredEntitiesStep step =
        DeleteRetiredEntitiesStep.builder()
            .entityService(entityService)
            // The tombstones are read when the step runs, not here: a source that fails then only
            // fails the optional step, while failing here would stop the whole job from starting.
            .tombstoneSource(retiredTombstoneSource)
            .checks(checks.orderedStream().toList())
            .handlers(handlers.orderedStream().toList())
            .lock(
                new DeleteRetiredEntitiesLock(
                    entityService, LOCK_TTL_MS, System::currentTimeMillis))
            .historyStore(retiredCleanupHistoryStore)
            .version(gitVersion.getVersion())
            .deletesEnabled(enabled)
            .deleteInCombinedJob(rolloutFinishedCheck.deletesInCombinedJob())
            .pausedTombstones(
                RetiredTombstoneKeys.parse(SETTINGS + "pausedTombstones", pausedTombstones, false))
            .immediateDeleteTombstones(
                RetiredTombstoneKeys.parse(
                    SETTINGS + "immediateDeleteTombstones", immediateDeleteTombstones, false))
            .forceRescanTombstones(
                RetiredTombstoneKeys.parse(
                    SETTINGS + "forceRescanTombstones", forceRescanTombstones, true))
            .runIdSupplier(() -> UUID.randomUUID().toString())
            .build();
    return new DeleteRetiredEntities(step);
  }

  /** {@code value}, or {@code fallback} with a warning when it is below {@code minimum}. */
  static long atLeast(
      final String name, final long value, final long minimum, final long fallback) {
    if (value >= minimum) {
      return value;
    }
    log.warn(
        "{}{} must be at least {}, got {}; using {}", SETTINGS, name, minimum, value, fallback);
    return fallback;
  }

  /**
   * Where the record lookups read their records' graph edges; null when the graph isn't stored in
   * Elasticsearch or OpenSearch, and they search alone.
   */
  @Nullable
  static GraphIndexSearch graphIndexSearch(final GraphService graphService) {
    return graphService instanceof ElasticSearchGraphService
        ? GraphEdgeReferenceLookup::searchGraphIndex
        : null;
  }
}
