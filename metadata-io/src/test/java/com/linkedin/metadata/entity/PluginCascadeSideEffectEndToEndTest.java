package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.DATA_PRODUCTS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.GLOBAL_TAGS_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataproduct.DataProductAssociation;
import com.linkedin.dataproduct.DataProductAssociationArray;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.dataproduct.DataProducts;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.dataproducts.sideeffects.DataProductAssetsSideEffect;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.MergedEntityRegistry;
import com.linkedin.metadata.models.registry.PluginEntityRegistryLoader;
import com.linkedin.metadata.models.registry.config.EntityRegistryLoadResult;
import com.linkedin.metadata.models.registry.config.LoadStatus;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.RelationshipFilter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A plugin jar's {@code postMCPSideEffect} cascading edits from a plugin entity to the datasets it
 * links to, and from a core entity (dataProduct) with no plugin entities at all.
 *
 * <p>The plugin is built by {@code :metadata-io:plugin-cascade-test-model} the way a customer
 * builds one (DataHub classes {@code compileOnly}) and loaded through the real {@link
 * PluginEntityRegistryLoader}; its classes are not on this test's classpath. Writes run through a
 * real {@link EntityServiceImpl} on H2. The async side-effect MCPs it produces are captured and
 * replayed one by one the way the MCE consumer ingests them. The graph index is a map the test
 * fills explicitly, so a link can be stored but not yet indexed.
 */
public class PluginCascadeSideEffectEndToEndTest {

  private static final String PLUGIN_DIR = "plugin-cascade-test-model/build/plugins/models";
  private static final ComparableVersion PLUGIN_VERSION = new ComparableVersion("0.0.0-dev");
  private static final String CASCADE_REGISTRY = "cascade-test-model";
  private static final String CORE_ONLY_REGISTRY = "cascade-core-only-model";
  private static final String CASCADE_HOOK =
      "com.mycompany.cascade.DatasetMetadataCascadeSideEffect";
  private static final String DATA_PRODUCT_HOOK =
      "com.mycompany.cascade.DataProductTagCascadeSideEffect";

  private static final String DATASET_METADATA = "datasetMetadata";
  private static final String DATASET_METADATA_INFO = "datasetMetadataInfo";
  private static final String DATASET_METADATA_REF = "datasetMetadataRef";
  private static final String DESCRIBED_BY = "DescribedBy";

  private static final Urn ACTOR = UrnUtils.getUrn("urn:li:corpuser:datahub");
  private static final Urn RECORD = UrnUtils.getUrn("urn:li:datasetMetadata:customer-records");
  private static final Urn PII = UrnUtils.getUrn("urn:li:tag:pii");
  private static final Urn CONFIDENTIAL = UrnUtils.getUrn("urn:li:tag:confidential");
  private static final Urn MEMBER_TAG = UrnUtils.getUrn("urn:li:tag:dataProductMember");
  private static final Urn DATA_PRODUCT = UrnUtils.getUrn("urn:li:dataProduct:orders");
  private static final Urn DS_A = dataset("db.schema.table_a");
  private static final Urn DS_B = dataset("db.schema.table_b");
  private static final Urn DS_C = dataset("db.schema.table_c");

  private static MergedEntityRegistry registry;
  private static PluginEntityRegistryLoader loader;

  private Database server;
  private EntityServiceImpl entityService;
  private OperationContext opContext;
  private final List<AspectsBatch> deferred = new ArrayList<>();
  private final Map<Urn, Set<Urn>> graphIndex = new HashMap<>();

  @BeforeClass
  public void loadPlugins() throws Exception {
    registry = (MergedEntityRegistry) TestOperationContexts.constructNewEntityRegistry();
    loader = new PluginEntityRegistryLoader(PLUGIN_DIR, 60, false, null);
    loader.withBaseRegistry(registry).start(true);
    // GMS appends Spring-provided side effects after the plugin loader has merged the plugin jars
    // (EntityRegistryFactory#entityRegistryPluginRefresh); do the same for the core data product
    // hook so the two run together.
    registry
        .getPluginFactory()
        .appendPlugins(
            List.of(), List.of(), List.of(), List.of(coreDataProductAssetsSideEffect()), List.of());
  }

  @BeforeMethod
  public void setup() {
    deferred.clear();
    graphIndex.clear();
    server = EbeanTestUtils.createTestServer(getClass().getSimpleName());
    EbeanAspectDao aspectDao =
        new EbeanAspectDao(
            PrimaryStorageTestUtils.ebeanResolver(server),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(server));
    EventProducer producer = mock(EventProducer.class);
    when(producer.produceMetadataChangeLog(any(OperationContext.class), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));
    entityService =
        spy(
            new EntityServiceImpl(
                aspectDao,
                producer,
                new PreProcessHooks(),
                new EntityServiceConfiguration().setAlwaysEmitChangeLog(false),
                mock(MetricUtils.class)));
    entityService.setUpdateIndicesService(mock(UpdateIndicesService.class));
    doAnswer(
            invocation -> {
              deferred.add(invocation.getArgument(1));
              return Stream.empty();
            })
        .when(entityService)
        .ingestProposalAsync(any(OperationContext.class), any(AspectsBatch.class));
    opContext = contextFor(registry);
  }

  // Items 1 and 6: loading and classloading.

  @Test
  public void testThePluginJarLoadsItsEntityAspectsAndHooksFromItsOwnClassLoader() {
    assertEquals(loadStatus(CASCADE_REGISTRY), LoadStatus.SUCCESS);
    assertEquals(loadStatus(CORE_ONLY_REGISTRY), LoadStatus.SUCCESS);

    EntitySpec datasetMetadata = registry.getEntitySpec(DATASET_METADATA);
    assertNotNull(datasetMetadata.getAspectSpec(DATASET_METADATA_INFO));
    assertNotNull(registry.getEntitySpec("dataset").getAspectSpec(DATASET_METADATA_REF));

    for (String hookClass : List.of(CASCADE_HOOK, DATA_PRODUCT_HOOK)) {
      MCPSideEffect hook = registeredHook(hookClass);
      assertNotSame(hook.getClass().getClassLoader(), getClass().getClassLoader());
      assertThrows(ClassNotFoundException.class, () -> Class.forName(hookClass));
    }
    // The core hook survives the plugin merge.
    registeredHook(DataProductAssetsSideEffect.class.getName());
  }

  // Item 2: outgoing links stored on the plugin entity.

  @Test
  public void testAnUpsertTagsEveryLinkedDatasetOnceTheSideEffectsAreIngested() {
    writeRecord(PII, DS_A, DS_B);

    assertTrue(tagsOn(DS_A).isEmpty(), "the cascade is async, after the commit");
    replaySideEffects();

    assertEquals(tagsOn(DS_A), Set.of(PII));
    assertEquals(tagsOn(DS_B), Set.of(PII));
    assertTrue(tagsOn(DS_C).isEmpty());
  }

  @Test
  public void testUnlinkingADatasetRemovesTheTagFromThatDatasetOnly() {
    writeRecord(PII, DS_A, DS_B);
    replaySideEffects();

    writeRecord(PII, DS_A);
    replaySideEffects();

    assertEquals(tagsOn(DS_A), Set.of(PII));
    assertTrue(tagsOn(DS_B).isEmpty());
  }

  @Test
  public void testChangingTheTagSwapsItOnEveryLinkedDataset() {
    writeRecord(PII, DS_A);
    replaySideEffects();

    writeRecord(CONFIDENTIAL, DS_A);
    replaySideEffects();

    assertEquals(tagsOn(DS_A), Set.of(CONFIDENTIAL));
  }

  @Test
  public void testDeletingTheRecordAspectRemovesTheTag() {
    writeRecord(PII, DS_A);
    replaySideEffects();

    entityService.deleteAspect(opContext, RECORD.toString(), DATASET_METADATA_INFO, Map.of(), true);
    replaySideEffects();

    assertTrue(tagsOn(DS_A).isEmpty());
  }

  @Test
  public void testDeletingTheRecordEntityRemovesTheTag() {
    writeRecordKey();
    writeRecord(PII, DS_A);
    replaySideEffects();

    entityService.deleteUrn(opContext, RECORD);
    replaySideEffects();

    assertTrue(tagsOn(DS_A).isEmpty());
  }

  @Test
  public void testRemovingTheCascadedTagKeepsTheSameTagAddedByAUser() {
    writeUserTags(DS_A, PII);
    writeRecord(PII, DS_A);
    replaySideEffects();

    writeRecord(PII);
    replaySideEffects();

    assertEquals(tagsOn(DS_A), Set.of(PII));
  }

  // Item 3: incoming links stored on the dataset, found through the graph.

  @Test
  public void testADatasetThatPointsAtTheRecordIsTaggedAndUntagged() {
    writeRef(DS_C, RECORD);
    indexRef(DS_C, RECORD);

    writeRecord(PII);
    replaySideEffects();
    assertEquals(tagsOn(DS_C), Set.of(PII));

    entityService.deleteAspect(opContext, RECORD.toString(), DATASET_METADATA_INFO, Map.of(), true);
    replaySideEffects();
    assertTrue(tagsOn(DS_C).isEmpty());
  }

  /**
   * Documents a gap rather than a requirement: the cascade reads incoming links from the graph
   * index, which is written asynchronously from the MCL. A link stored moments before the record
   * edit is missed, and nothing re-runs the cascade later because the hook only watches the
   * record's aspect.
   */
  @Test
  public void testAnIncomingLinkTheGraphHasNotIndexedYetIsMissed() {
    writeRef(DS_C, RECORD);

    writeRecord(PII);
    replaySideEffects();

    assertTrue(tagsOn(DS_C).isEmpty());
  }

  // Item 5: plugin hook on a core entity, next to the core hook.

  @Test
  public void testAPluginHookOnDataProductRunsAlongsideTheCoreAssetsHook() {
    writeRecord(PII, DS_A);
    writeDataProductAssets(DS_A);
    replaySideEffects();

    assertEquals(tagsOn(DS_A), Set.of(PII, MEMBER_TAG));
    assertEquals(dataProductsOn(DS_A), Set.of(DATA_PRODUCT));

    writeDataProductAssets();
    replaySideEffects();

    assertEquals(tagsOn(DS_A), Set.of(PII));
    assertTrue(dataProductsOn(DS_A).isEmpty());
  }

  // Item 7: loop safety.

  @Test
  public void testTheCascadedWritesDoNotTriggerAnotherCascade() {
    writeRecord(PII, DS_A, DS_B);
    assertEquals(deferredItems().size(), 2);

    int replayed = replaySideEffects();

    assertEquals(replayed, 2);
    assertTrue(deferred.isEmpty(), "replaying the dataset patches produced more side effects");
  }

  // Item 8: failure behaviour.

  @Test
  public void testAFailingPostCommitHookDoesNotFailTheWriteOrTheOtherHooks() {
    opContext = contextFor(withExtraHookFirst(registry, new FailingPostCommitHook()));

    writeRecord(PII, DS_A);

    assertNotNull(storedRecord());
    replaySideEffects();
    assertEquals(tagsOn(DS_A), Set.of(PII));
  }

  @Test
  public void testAFailingPreCommitHookFailsTheWriteAndCommitsNothing() {
    opContext = contextFor(withExtraHookFirst(registry, new FailingPreCommitHook()));

    assertThrows(RuntimeException.class, () -> writeRecord(PII, DS_A));

    assertNull(storedRecord());
    assertTrue(deferred.isEmpty());
  }

  // Writes.

  private void writeRecord(@Nullable Urn tag, Urn... linkedDatasets) {
    String linked =
        Stream.of(linkedDatasets)
            .map(urn -> "\"" + urn + "\"")
            .collect(Collectors.joining(",", "[", "]"));
    String json =
        tag == null
            ? String.format("{\"linkedDatasets\":%s}", linked)
            : String.format("{\"tag\":\"%s\",\"linkedDatasets\":%s}", tag, linked);
    writeJson(RECORD, DATASET_METADATA_INFO, json);
  }

  private void writeRecordKey() {
    writeJson(RECORD, "datasetMetadataKey", "{\"id\":\"customer-records\"}");
  }

  private void writeRef(Urn dataset, Urn record) {
    writeJson(dataset, DATASET_METADATA_REF, String.format("{\"datasetMetadata\":\"%s\"}", record));
  }

  /** Plugin aspects are written as JSON MCPs: their classes only exist in the plugin jar. */
  private void writeJson(Urn urn, String aspectName, String json) {
    MetadataChangeProposal mcp =
        new MetadataChangeProposal()
            .setEntityType(urn.getEntityType())
            .setEntityUrn(urn)
            .setChangeType(ChangeType.UPSERT)
            .setAspectName(aspectName)
            .setAspect(
                new GenericAspect()
                    .setContentType("application/json")
                    .setValue(ByteString.copyString(json, StandardCharsets.UTF_8)));
    entityService.ingestProposal(opContext, mcp, stamp(), false);
  }

  private void writeUserTags(Urn dataset, Urn tag) {
    write(
        dataset,
        GLOBAL_TAGS_ASPECT_NAME,
        new GlobalTags()
            .setTags(
                new TagAssociationArray(new TagAssociation().setTag(new TagUrn(tag.getId())))));
  }

  private void writeDataProductAssets(Urn... assets) {
    DataProductAssociationArray associations = new DataProductAssociationArray();
    for (Urn asset : assets) {
      associations.add(new DataProductAssociation().setDestinationUrn(asset));
    }
    write(
        DATA_PRODUCT,
        DATA_PRODUCT_PROPERTIES_ASPECT_NAME,
        new DataProductProperties().setName("orders").setAssets(associations));
  }

  private void write(Urn urn, String aspectName, RecordTemplate record) {
    entityService.ingestProposal(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(urn)
                        .aspectName(aspectName)
                        .recordTemplate(record)
                        .auditStamp(stamp())
                        .build(opContext.getAspectRetriever())))
            .build(opContext),
        false);
  }

  private void indexRef(Urn dataset, Urn record) {
    graphIndex.computeIfAbsent(record, k -> new LinkedHashSet<>()).add(dataset);
  }

  /**
   * Ingests each captured side-effect MCP on its own, as the MCE consumer does, and returns how
   * many it ingested. Side effects of the replayed writes are captured again, not replayed.
   */
  private int replaySideEffects() {
    List<MCPItem> items = deferredItems();
    deferred.clear();
    for (MCPItem item : items) {
      entityService.ingestProposal(
          opContext, item.getMetadataChangeProposal(), item.getAuditStamp(), false);
    }
    return items.size();
  }

  private List<MCPItem> deferredItems() {
    return deferred.stream()
        .flatMap(batch -> batch.getMCPItems().stream())
        .collect(Collectors.toList());
  }

  // Reads.

  private Set<Urn> tagsOn(Urn dataset) {
    GlobalTags tags =
        (GlobalTags) entityService.getLatestAspect(opContext, dataset, GLOBAL_TAGS_ASPECT_NAME);
    if (tags == null) {
      return Set.of();
    }
    return tags.getTags().stream().map(TagAssociation::getTag).collect(Collectors.toSet());
  }

  private Set<Urn> dataProductsOn(Urn dataset) {
    DataProducts products =
        (DataProducts) entityService.getLatestAspect(opContext, dataset, DATA_PRODUCTS_ASPECT_NAME);
    if (products == null) {
      return Set.of();
    }
    return products.getDataProducts().stream()
        .map(DataProductAssociation::getDestinationUrn)
        .collect(Collectors.toSet());
  }

  @Nullable
  private RecordTemplate storedRecord() {
    return entityService.getLatestAspect(opContext, RECORD, DATASET_METADATA_INFO);
  }

  // Registry and context.

  private static LoadStatus loadStatus(String registryId) {
    EntityRegistryLoadResult result =
        loader.getPatchRegistries().get(registryId).get(PLUGIN_VERSION).getSecond();
    return result.getLoadResult();
  }

  private static MCPSideEffect registeredHook(String className) {
    return registry.getAllMCPSideEffects().stream()
        .filter(hook -> hook.getClass().getName().equals(className))
        .findFirst()
        .orElseThrow(() -> new AssertionError(className + " is not registered"));
  }

  private static EntityRegistry withExtraHookFirst(EntityRegistry base, MCPSideEffect hook) {
    List<MCPSideEffect> hooks = new ArrayList<>();
    hooks.add(hook);
    hooks.addAll(base.getAllMCPSideEffects());
    EntityRegistry spied = spy(base);
    doReturn(hooks).when(spied).getAllMCPSideEffects();
    return spied;
  }

  private OperationContext contextFor(EntityRegistry entityRegistry) {
    return TestOperationContexts.systemContext(
        null,
        null,
        null,
        () -> entityRegistry,
        () ->
            io.datahubproject.metadata.context.RetrieverContext.builder()
                .aspectRetriever(
                    EntityServiceAspectRetriever.builder()
                        .entityService(entityService)
                        .entityRegistry(entityRegistry)
                        .build())
                .cachingAspectRetriever(
                    TestOperationContexts.emptyActiveUsersAspectRetriever(() -> entityRegistry))
                .graphRetriever(new MapGraphRetriever(graphIndex))
                .searchRetriever(SearchRetriever.EMPTY)
                .build(),
        null,
        context ->
            ((EntityServiceAspectRetriever) context.getAspectRetriever())
                .setSystemOperationContext(context),
        null);
  }

  private static DataProductAssetsSideEffect coreDataProductAssetsSideEffect() {
    return new DataProductAssetsSideEffect()
        .setConfig(
            AspectPluginConfig.builder()
                .enabled(true)
                .className(DataProductAssetsSideEffect.class.getName())
                .supportedOperations(
                    List.of("CREATE", "CREATE_ENTITY", "UPSERT", "RESTATE", "DELETE"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName("dataProduct")
                            .aspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  private static AspectPluginConfig recordHookConfig(Class<?> hook) {
    return AspectPluginConfig.builder()
        .enabled(true)
        .className(hook.getName())
        .supportedOperations(List.of("CREATE", "CREATE_ENTITY", "UPSERT", "DELETE"))
        .supportedEntityAspectNames(
            List.of(
                AspectPluginConfig.EntityAspectName.builder()
                    .entityName(DATASET_METADATA)
                    .aspectName(DATASET_METADATA_INFO)
                    .build()))
        .build();
  }

  private static AuditStamp stamp() {
    return new AuditStamp().setTime(System.currentTimeMillis()).setActor(ACTOR);
  }

  private static Urn dataset(String name) {
    return UrnUtils.getUrn(
        String.format("urn:li:dataset:(urn:li:dataPlatform:hive,%s,PROD)", name));
  }

  /**
   * Answers the INCOMING {@code DescribedBy} lookup the cascade hook makes from a map of record urn
   * to the datasets that point at it.
   */
  private static final class MapGraphRetriever implements GraphRetriever {
    private final Map<Urn, Set<Urn>> index;

    private MapGraphRetriever(Map<Urn, Set<Urn>> index) {
      this.index = index;
    }

    @Nonnull
    @Override
    public RelatedEntitiesScrollResult scrollRelatedEntities(
        @Nullable Set<String> sourceTypes,
        @Nonnull Filter sourceEntityFilter,
        @Nullable Set<String> destinationTypes,
        @Nonnull Filter destinationEntityFilter,
        @Nonnull Set<String> relationshipTypes,
        @Nonnull RelationshipFilter relationshipFilter,
        @Nonnull List<SortCriterion> sortCriteria,
        @Nullable String scrollId,
        @Nullable Integer count,
        @Nullable Long startTimeMillis,
        @Nullable Long endTimeMillis) {
      List<RelatedEntities> edges = new ArrayList<>();
      if (relationshipTypes.contains(DESCRIBED_BY)
          && relationshipFilter.getDirection() == RelationshipDirection.INCOMING) {
        for (String anchor : urnValues(sourceEntityFilter)) {
          for (Urn dataset : index.getOrDefault(UrnUtils.getUrn(anchor), Set.of())) {
            edges.add(
                new RelatedEntities(
                    DESCRIBED_BY,
                    dataset.toString(),
                    anchor,
                    RelationshipDirection.INCOMING,
                    null));
          }
        }
      }
      return new RelatedEntitiesScrollResult(edges.size(), edges.size(), null, edges);
    }

    private static List<String> urnValues(Filter filter) {
      return Optional.ofNullable(filter.getOr()).stream()
          .flatMap(Collection::stream)
          .flatMap(conjunction -> conjunction.getAnd().stream())
          .filter(criterion -> "urn".equals(criterion.getField()))
          .map(Criterion::getValues)
          .flatMap(Collection::stream)
          .collect(Collectors.toList());
    }
  }

  private static final class FailingPostCommitHook extends MCPSideEffect {
    private AspectPluginConfig config = recordHookConfig(FailingPostCommitHook.class);

    @Override
    protected Stream<ChangeMCP> applyMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<ChangeMCP> changeMCPS,
        @Nonnull RetrieverContext retrieverContext) {
      return Stream.empty();
    }

    @Override
    protected Stream<MCPItem> postMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<MCLItem> mclItems,
        @Nonnull RetrieverContext retrieverContext) {
      if (mclItems.isEmpty()) {
        return Stream.empty();
      }
      throw new IllegalStateException("post-commit hook failed");
    }

    @Nonnull
    @Override
    public AspectPluginConfig getConfig() {
      return config;
    }

    @Override
    public FailingPostCommitHook setConfig(@Nonnull AspectPluginConfig config) {
      this.config = config;
      return this;
    }
  }

  private static final class FailingPreCommitHook extends MCPSideEffect {
    private AspectPluginConfig config = recordHookConfig(FailingPreCommitHook.class);

    @Override
    protected Stream<ChangeMCP> applyMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<ChangeMCP> changeMCPS,
        @Nonnull RetrieverContext retrieverContext) {
      if (changeMCPS.isEmpty()) {
        return Stream.empty();
      }
      throw new IllegalStateException("pre-commit hook failed");
    }

    @Override
    protected Stream<MCPItem> postMCPSideEffect(
        @Nonnull OperationFingerprint operationContext,
        Collection<MCLItem> mclItems,
        @Nonnull RetrieverContext retrieverContext) {
      return Stream.empty();
    }

    @Nonnull
    @Override
    public AspectPluginConfig getConfig() {
      return config;
    }

    @Override
    public FailingPreCommitHook setConfig(@Nonnull AspectPluginConfig config) {
      this.config = config;
      return this;
    }
  }
}
