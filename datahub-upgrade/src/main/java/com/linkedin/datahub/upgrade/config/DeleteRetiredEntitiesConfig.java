package com.linkedin.datahub.upgrade.config;

import com.linkedin.datahub.upgrade.conditions.PreUpgradeCleanupAnalysisCondition;
import com.linkedin.datahub.upgrade.kubernetes.KubernetesApiAccessor;
import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.datahub.upgrade.system.retired.AssertionRecordLookup;
import com.linkedin.datahub.upgrade.system.retired.BrowsePathPlace;
import com.linkedin.datahub.upgrade.system.retired.CatalogFieldPlace;
import com.linkedin.datahub.upgrade.system.retired.CatalogFieldReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredEntities;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredEntitiesLock;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredEntitiesStep;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredRecordsHandler;
import com.linkedin.datahub.upgrade.system.retired.DeprecationReplacementPlace;
import com.linkedin.datahub.upgrade.system.retired.EntityRetiredCleanupHistoryStore;
import com.linkedin.datahub.upgrade.system.retired.FormAssignmentReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.IncidentEntitiesPlace;
import com.linkedin.datahub.upgrade.system.retired.IncidentRecordLookup;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.GraphIndexSearch;
import com.linkedin.datahub.upgrade.system.retired.LifecycleStageTypeListPlace;
import com.linkedin.datahub.upgrade.system.retired.LineageQueryPlace;
import com.linkedin.datahub.upgrade.system.retired.MetadataTestReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.OwnerTypesPlace;
import com.linkedin.datahub.upgrade.system.retired.PageModuleAssetPlace;
import com.linkedin.datahub.upgrade.system.retired.PageModuleFilterReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.PlaceReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.PolicyReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.RecordRetiredRelease;
import com.linkedin.datahub.upgrade.system.retired.RecordRetiredReleaseStep;
import com.linkedin.datahub.upgrade.system.retired.RegistryTombstoneSource;
import com.linkedin.datahub.upgrade.system.retired.RelationshipFields;
import com.linkedin.datahub.upgrade.system.retired.RelationshipReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.RelationshipReferencePlace;
import com.linkedin.datahub.upgrade.system.retired.RemoveRetiredReferencesHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredCleanupHistoryStore;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordLookup;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordStoreDeleter;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookupsCheck;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneCheck;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneKeys;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneSource;
import com.linkedin.datahub.upgrade.system.retired.RetiredWriterPool;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.datahub.upgrade.system.retired.SavedViewReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.SchemaFieldRecordLookup;
import com.linkedin.datahub.upgrade.system.retired.SearchTemplateTypeListPlace;
import com.linkedin.datahub.upgrade.system.retired.StructuredPropertyTypeListPlace;
import com.linkedin.datahub.upgrade.system.retired.StructuredPropertyValuePlace;
import com.linkedin.datahub.upgrade.system.retired.TypeListReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.UsageTopUserReferenceLookup;
import com.linkedin.datahub.upgrade.system.retired.VersionSetRecordLookup;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.aspect.consistency.fix.DeleteIndexDocumentsFix;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.EntityDocumentIdHasher;
import com.linkedin.metadata.service.IncidentService;
import com.linkedin.metadata.systemmetadata.ESSystemMetadataDAO;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.version.GitVersion;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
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
@Conditional(PreUpgradeCleanupAnalysisCondition.RetiredCleanupBeansCondition.class)
public class DeleteRetiredEntitiesConfig {

  /** The pause between two reference writes of one writer, so the consumers aren't flooded. */
  private static final long REFERENCE_WRITE_DELAY_MS = 100;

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

  /** The tombstones of the entity registry the run's context carries. */
  @Bean
  public RetiredTombstoneSource retiredTombstoneSource() {
    return new RegistryTombstoneSource();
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
   * check and before any handler: a reference found stops the tombstone before anything is written,
   * unless a {@link RetiredReferencePlace} removes it. Places remove only when a {@link
   * RetiredReferenceRemover} bean exists; without one, every Warn reference stops the tombstone.
   */
  @Bean
  @Order(Ordered.HIGHEST_PRECEDENCE + 1)
  public RetiredReferenceLookupsCheck retiredReferenceLookupsCheck(
      final ObjectProvider<RetiredReferenceLookup> lookups,
      final ObjectProvider<RetiredReferencePlace> places,
      final ObjectProvider<RetiredReferenceRemover> writer) {
    final Set<String> removedLookups =
        writer.getIfAvailable() == null
            ? Set.of()
            : places.orderedStream().map(RetiredReferencePlace::id).collect(Collectors.toSet());
    return new RetiredReferenceLookupsCheck(
        "referenceLookups", lookups.orderedStream().toList(), removedLookups);
  }

  /**
   * Leaves out the edges of the records the record lookups below decide. Reads the search index or
   * Neo4j, whichever stores the graph; with any other graph backend, the lookups and places that
   * read it don't look.
   */
  @Bean
  public IncomingEdgeIndex retiredIncomingEdgeIndex(
      final GraphService graphService, final ObjectProvider<RetiredRecordLookup> recordLookups) {
    return new IncomingEdgeIndex(
        graphService instanceof ElasticSearchGraphService
            ? IncomingEdgeIndex::searchGraphIndex
            : null,
        graphService instanceof Neo4jGraphService neo4jGraph ? neo4jGraph : null,
        recordLookups.orderedStream().toList());
  }

  @Bean
  public RelationshipFields retiredRelationshipFields(final EntityRegistry entityRegistry) {
    return new RelationshipFields(
        entityRegistry, RelationshipFields.leavesByCatalog(ReferenceCatalog.load(entityRegistry)));
  }

  /** The edges into the type whose references the cleanup can't remove. */
  @Bean
  public GraphEdgeReferenceLookup graphEdgeReferenceLookup(
      final IncomingEdgeIndex retiredIncomingEdgeIndex,
      final RelationshipFields retiredRelationshipFields) {
    return new GraphEdgeReferenceLookup(retiredIncomingEdgeIndex, retiredRelationshipFields);
  }

  /**
   * The edges into the type whose references the place below removes, and the referrers it left in
   * the last run, which it reads back through the place.
   */
  @Bean
  public RelationshipReferenceLookup relationshipReferenceLookup(
      final IncomingEdgeIndex retiredIncomingEdgeIndex,
      final RelationshipFields retiredRelationshipFields,
      final RelationshipReferencePlace relationshipReferencePlace) {
    return new RelationshipReferenceLookup(
        retiredIncomingEdgeIndex, retiredRelationshipFields, relationshipReferencePlace);
  }

  /** First among the places: the ownership types place below derives from what it removes. */
  @Bean
  @Order(10)
  public RelationshipReferencePlace relationshipReferencePlace(
      final IncomingEdgeIndex retiredIncomingEdgeIndex,
      final RelationshipFields retiredRelationshipFields,
      final AspectDao aspectDao) {
    return new RelationshipReferencePlace(
        retiredIncomingEdgeIndex, retiredRelationshipFields, aspectDao);
  }

  // Urns stored where no @Relationship makes a graph edge to the type: one place per kind, each
  // with a Warn lookup of the same id that runs the place's own search. @Order is the order the
  // handler runs the places in. The ownership types go after the owners they are derived from. The
  // entity-type list places below come last.

  @Bean
  @Order(20)
  public LineageQueryPlace lineageQueryPlace(final AspectDao aspectDao) {
    return new LineageQueryPlace(aspectDao);
  }

  @Bean
  public PlaceReferenceLookup lineageQueryReferenceLookup(
      final LineageQueryPlace lineageQueryPlace) {
    return new PlaceReferenceLookup(lineageQueryPlace, "lineage's query urns");
  }

  @Bean
  @Order(21)
  public StructuredPropertyValuePlace structuredPropertyValuePlace(
      @Qualifier("searchService") final SearchService searchService, final AspectDao aspectDao) {
    return new StructuredPropertyValuePlace(searchService, aspectDao);
  }

  @Bean
  public PlaceReferenceLookup structuredPropertyValueReferenceLookup(
      final StructuredPropertyValuePlace structuredPropertyValuePlace) {
    return new PlaceReferenceLookup(
        structuredPropertyValuePlace, "values of urn-typed structured properties");
  }

  @Bean
  @Order(22)
  public DeprecationReplacementPlace deprecationReplacementPlace(final AspectDao aspectDao) {
    return new DeprecationReplacementPlace(aspectDao);
  }

  @Bean
  public PlaceReferenceLookup deprecationReplacementReferenceLookup(
      final DeprecationReplacementPlace deprecationReplacementPlace) {
    return new PlaceReferenceLookup(deprecationReplacementPlace, "deprecations' replacement");
  }

  @Bean
  @Order(23)
  public PageModuleAssetPlace pageModuleAssetPlace(final AspectDao aspectDao) {
    return new PageModuleAssetPlace(aspectDao);
  }

  @Bean
  public PlaceReferenceLookup pageModuleAssetReferenceLookup(
      final PageModuleAssetPlace pageModuleAssetPlace) {
    return new PlaceReferenceLookup(pageModuleAssetPlace, "home page modules' asset lists");
  }

  @Bean
  @Order(24)
  public BrowsePathPlace browsePathPlace(final AspectDao aspectDao) {
    return new BrowsePathPlace(aspectDao);
  }

  @Bean
  public PlaceReferenceLookup browsePathReferenceLookup(final BrowsePathPlace browsePathPlace) {
    return new PlaceReferenceLookup(browsePathPlace, "browse paths");
  }

  @Bean
  @Order(30)
  public OwnerTypesPlace ownerTypesPlace(
      @Qualifier("searchService") final SearchService searchService, final AspectDao aspectDao) {
    return new OwnerTypesPlace(searchService, aspectDao);
  }

  @Bean
  public PlaceReferenceLookup ownerTypesReferenceLookup(final OwnerTypesPlace ownerTypesPlace) {
    return new PlaceReferenceLookup(ownerTypesPlace, "ownership's owners by ownership type");
  }

  @Bean
  @Order(31)
  public IncidentEntitiesPlace incidentEntitiesPlace(final AspectDao aspectDao) {
    return new IncidentEntitiesPlace(aspectDao);
  }

  @Bean
  public PlaceReferenceLookup incidentEntitiesReferenceLookup(
      final IncidentEntitiesPlace incidentEntitiesPlace) {
    return new PlaceReferenceLookup(
        incidentEntitiesPlace, "incidents also on entities of another type");
  }

  /** Reports usage statistics' top users of the type, which no place removes and none stop. */
  @Bean
  public UsageTopUserReferenceLookup usageTopUserReferenceLookup(
      final TimeseriesAspectService timeseriesAspectService) {
    return new UsageTopUserReferenceLookup(timeseriesAspectService);
  }

  /**
   * Deletes the records the record lookups below find, before the type's own data. First among the
   * handlers.
   */
  @Bean
  @Order(50)
  public DeleteRetiredRecordsHandler deleteRetiredRecordsHandler(
      final ObjectProvider<RetiredRecordLookup> recordLookups,
      final RolloutFinishedCheck rolloutFinishedCheck,
      final RetiredWriterPool retiredWriterPool) {
    return new DeleteRetiredRecordsHandler(
        recordLookups.orderedStream().toList(), rolloutFinishedCheck, retiredWriterPool);
  }

  /**
   * Writes the removal of a Warn reference. With this bean, the Warn references the places find are
   * removed instead of stopping the tombstone.
   */
  @Bean
  public RetiredReferenceRemover retiredReferenceRemover(final EntityService<?> entityService) {
    return new RetiredReferenceRemover(entityService, RetiredReferenceRemover.DEFAULT_MAX_ATTEMPTS);
  }

  /**
   * Removes the Warn references the places find, through {@link #retiredReferenceRemover}, after
   * the records above and before the type's own data.
   */
  @Bean
  @Order(60)
  public RemoveRetiredReferencesHandler removeRetiredReferencesHandler(
      final ObjectProvider<RetiredReferencePlace> places,
      final ObjectProvider<RetiredReferenceRemover> writer,
      final EntityService<?> entityService,
      final RetiredRecordStoreDeleter retiredRecordStoreDeleter,
      final RolloutFinishedCheck rolloutFinishedCheck,
      final RetiredWriterPool retiredWriterPool) {
    return RemoveRetiredReferencesHandler.builder()
        .places(places.orderedStream().toList())
        .writer(writer.getIfAvailable())
        .entityService(entityService)
        .entityDeleter(retiredRecordStoreDeleter)
        .rolloutFinishedCheck(rolloutFinishedCheck)
        .writeDelayMs(REFERENCE_WRITE_DELAY_MS)
        .writerPool(retiredWriterPool)
        .build();
  }

  /**
   * The writers both handlers above write with. Each handler runs its writes on them, page by page,
   * and returns only once they are done, so the records are all deleted before any reference is
   * removed.
   */
  @Bean
  public RetiredWriterPool retiredWriterPool(
      @Value("${systemUpdate.deleteRetiredEntities.writers}") final int writers) {
    return new RetiredWriterPool(
        (int) atLeast("writers", writers, 1, 1), Thread::sleep, System::currentTimeMillis);
  }

  // Records that exist only for entities of the type: one lookup per kind, each a Delete place.
  // Each record is deleted as the product's API deletes that kind, through the system entity
  // client, so its delete hooks run. Schema fields are the exception: their urn holds the urn of an
  // entity of the type, which the entity service refuses once the type is gone from the registry,
  // so they are deleted by urn from each store, with no hooks. @Order is the delete order:
  // incidents before the assertions whose delete hooks also touch them.

  /**
   * Deletes by urn from each store the records whose key holds a urn of the type: schema fields of
   * the type's entities, and, with {@code cascade}, entities whose key aspect refers to one.
   */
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

  @Bean
  public PageModuleFilterReferenceLookup pageModuleFilterReferenceLookup(
      final AspectDao aspectDao) {
    return new PageModuleFilterReferenceLookup(aspectDao);
  }

  // Entity-type lists in definitions: one Warn place per kind of definition, and a lookup with the
  // same id that counts what the place removes and keeps what it leaves. They read primary storage
  // as stored, like the stored filters above.

  /**
   * After the structured property values, so a run removes a property's values before the type
   * leaves its allowedTypes. The value place finds them either way, so a value left in one run is
   * still removed in the next.
   */
  @Bean
  @Order(40)
  public StructuredPropertyTypeListPlace structuredPropertyTypeListPlace(
      final AspectDao aspectDao) {
    return new StructuredPropertyTypeListPlace(aspectDao);
  }

  @Bean
  public TypeListReferenceLookup structuredPropertyTypeListLookup(
      final StructuredPropertyTypeListPlace structuredPropertyTypeListPlace) {
    return new TypeListReferenceLookup(structuredPropertyTypeListPlace);
  }

  @Bean
  @Order(41)
  public LifecycleStageTypeListPlace lifecycleStageTypeListPlace(final AspectDao aspectDao) {
    return new LifecycleStageTypeListPlace(aspectDao);
  }

  @Bean
  public TypeListReferenceLookup lifecycleStageTypeListLookup(
      final LifecycleStageTypeListPlace lifecycleStageTypeListPlace) {
    return new TypeListReferenceLookup(lifecycleStageTypeListPlace);
  }

  /** Every template it finds is left: an empty type list there means every type. */
  @Bean
  @Order(42)
  public SearchTemplateTypeListPlace searchTemplateTypeListPlace(final AspectDao aspectDao) {
    return new SearchTemplateTypeListPlace(aspectDao);
  }

  @Bean
  public TypeListReferenceLookup searchTemplateTypeListLookup(
      final SearchTemplateTypeListPlace searchTemplateTypeListPlace) {
    return new TypeListReferenceLookup(searchTemplateTypeListPlace);
  }

  /**
   * Removes the retired type's urns from the schema catalog fields no lookup or place above reads,
   * as each field's rule says. Runs after every other place, and reads the lookups when it runs to
   * leave out the fields they cover.
   */
  @Bean
  @Order(70)
  public CatalogFieldPlace catalogFieldPlace(
      final EntityRegistry entityRegistry,
      final AspectDao aspectDao,
      final ObjectProvider<RetiredReferenceLookup> lookups) {
    return new CatalogFieldPlace(
        ReferenceCatalog.load(entityRegistry), aspectDao, () -> lookups.orderedStream().toList());
  }

  @Bean
  public PlaceReferenceLookup catalogFieldStripsReferenceLookup(
      final CatalogFieldPlace catalogFieldPlace) {
    return new PlaceReferenceLookup(
        catalogFieldPlace, "schema catalog fields no other lookup reads, without a Stop rule");
  }

  /**
   * The Stop lookup for the schema catalog fields with a Stop rule that no lookup above reads. The
   * check runs it after every other lookup, whatever the order, and it reads the other lookups when
   * it runs to leave out the fields they cover.
   */
  @Bean
  @Order(Ordered.LOWEST_PRECEDENCE)
  public CatalogFieldReferenceLookup catalogFieldReferenceLookup(
      final EntityRegistry entityRegistry,
      final AspectDao aspectDao,
      final ObjectProvider<RetiredReferenceLookup> lookups) {
    return new CatalogFieldReferenceLookup(
        ReferenceCatalog.load(entityRegistry), aspectDao, () -> lookups.orderedStream().toList());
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
        ? IncomingEdgeIndex::searchGraphIndex
        : null;
  }
}
