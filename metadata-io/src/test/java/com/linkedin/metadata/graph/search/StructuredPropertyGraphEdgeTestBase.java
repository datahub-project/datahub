package com.linkedin.metadata.graph.search;

import static com.linkedin.metadata.Constants.FORCE_INDEXING_KEY;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME;
import static com.linkedin.metadata.search.utils.QueryUtils.EMPTY_FILTER;
import static com.linkedin.metadata.search.utils.QueryUtils.newFilter;
import static com.linkedin.metadata.search.utils.QueryUtils.newRelationshipFilter;
import static io.datahubproject.test.search.SearchTestUtils.TEST_GRAPH_SERVICE_CONFIG;
import static org.testng.Assert.assertEquals;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.EdgeUrnType;
import com.linkedin.metadata.aspect.models.graph.RelatedEntity;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.graph.RelatedEntitiesResult;
import com.linkedin.metadata.graph.elastic.ESGraphQueryDAO;
import com.linkedin.metadata.graph.elastic.ESGraphWriteDAO;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.models.registry.MergedEntityRegistry;
import com.linkedin.metadata.models.registry.SnapshotEntityRegistry;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.service.StructuredPropertyGraphEdgeExtractor;
import com.linkedin.metadata.service.UpdateGraphIndicesService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.search.SearchTestUtils;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Proves that URN-valued, {@code isRelationship} structured-property assignments materialize
 * traversable graph edges via the existing single-hop relationships API ({@link
 * com.linkedin.metadata.graph.GraphService#findRelatedEntities}). Drives real {@code
 * structuredProperties} MCLs through {@link UpdateGraphIndicesService} against a real graph index.
 */
public abstract class StructuredPropertyGraphEdgeTestBase extends AbstractTestNGSpringContextTests {

  @Nonnull
  protected abstract SearchClientShim<?> getSearchClient();

  @Nonnull
  protected abstract ElasticSearchConfiguration getElasticSearchConfiguration();

  @Nonnull
  protected abstract ESBulkProcessor getBulkProcessor();

  @Nonnull
  protected abstract ESIndexBuilder getIndexBuilder();

  private static final Urn SOURCE_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,sp_graph.source,PROD)");
  private static final Urn DEST_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,sp_graph.dest,PROD)");

  private static final Urn REL_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:governedBy");
  // The relationshipType the property points at. Edges are keyed by this URN, not the
  // structured-property URN.
  private static final Urn REL_TYPE_URN = UrnUtils.getUrn("urn:li:relationshipType:governedBy");
  private static final Urn SHARED_TYPE_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:alsoGovernedBy");
  private static final Urn NON_REL_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:notARelationship");
  private static final Urn STRING_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:aStringProperty");

  private static final Urn URN_DATA_TYPE = UrnUtils.getUrn("urn:li:dataType:datahub.urn");
  private static final Urn STRING_DATA_TYPE = UrnUtils.getUrn("urn:li:dataType:datahub.string");
  private static final Urn ENTITY_TYPE_DATASET =
      UrnUtils.getUrn("urn:li:entityType:datahub.dataset");

  private final IndexConvention indexConvention =
      IndexConventionImpl.noPrefix("MD5", SearchTestUtils.DEFAULT_ENTITY_INDEX_CONFIGURATION);

  private ElasticSearchGraphService graphService;
  private UpdateGraphIndicesService updateService;
  private OperationContext opContext;

  @BeforeClass
  public void setup() {
    opContext = TestOperationContexts.systemContextNoSearchAuthorization(buildAspectRetriever());
    graphService = buildGraphService();
    graphService.reindexAll(opContext, Collections.emptySet());
    updateService = UpdateGraphIndicesService.withService(graphService);
  }

  @BeforeMethod
  public void wipe() throws Exception {
    syncAfterWrite();
    graphService.clear(opContext);
    syncAfterWrite();
  }

  @Test
  public void testRelationshipPropertyMaterializesTraversableEdge() throws Exception {
    assign(SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString());
    syncAfterWrite();

    // OUTGOING: from source dataset we reach the destination via the property-URN relationship type
    RelatedEntitiesResult outgoing = findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING);
    assertEquals(outgoing.getTotal(), 1);
    assertEquals(outgoing.getEntities().get(0).getUrn(), DEST_DATASET.toString());
    assertEquals(outgoing.getEntities().get(0).getRelationshipType(), REL_TYPE_URN.toString());

    // INCOMING: from destination dataset we reach back the source via the same relationship type
    RelatedEntitiesResult incoming = findRelated(DEST_DATASET, RelationshipDirection.INCOMING);
    assertEquals(incoming.getTotal(), 1);
    assertEquals(incoming.getEntities().get(0).getUrn(), SOURCE_DATASET.toString());
  }

  @Test
  public void testClearingAssignmentRemovesEdge() throws Exception {
    assign(SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString());
    syncAfterWrite();
    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 1);

    // Re-assign with the property cleared (empty structuredProperties), previous value present.
    clear(SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString());
    syncAfterWrite();

    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 0);
    assertEquals(findRelated(DEST_DATASET, RelationshipDirection.INCOMING).getTotal(), 0);
  }

  @Test
  public void testRemoveEdgesByLifecycleOwnerReapsAllEdgesOfTheProperty() throws Exception {
    assign(SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString());
    Urn secondSource =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,sp_graph.source2,PROD)");
    assign(secondSource, REL_PROPERTY_URN, DEST_DATASET.toString());
    syncAfterWrite();
    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 1);
    assertEquals(findRelated(secondSource, RelationshipDirection.OUTGOING).getTotal(), 1);

    graphService.removeEdgesByLifecycleOwner(opContext, REL_PROPERTY_URN);
    syncAfterWrite();

    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 0);
    assertEquals(findRelated(secondSource, RelationshipDirection.OUTGOING).getTotal(), 0);
  }

  @Test
  public void testRemoveEdgesByLifecycleOwnerIgnoresNativeRelationshipEdges() throws Exception {
    graphService.addEdge(
        opContext,
        new Edge(
            SOURCE_DATASET, DEST_DATASET, REL_TYPE_URN.toString(), null, null, null, null, null));
    syncAfterWrite();
    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 1);

    graphService.removeEdgesByLifecycleOwner(opContext, REL_PROPERTY_URN);
    syncAfterWrite();

    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 1);
  }

  @Test
  public void testDeletingOneOfTwoPropertiesSharingATypeKeepsTheOthersEdges() throws Exception {
    assign(SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString());
    assign(SOURCE_DATASET, SHARED_TYPE_PROPERTY_URN, DEST_DATASET.toString());
    syncAfterWrite();
    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 2);

    deleteProperty(REL_PROPERTY_URN);
    syncAfterWrite();

    RelatedEntitiesResult remaining = findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING);
    assertEquals(remaining.getTotal(), 1);
    assertEquals(remaining.getEntities().get(0).getUrn(), DEST_DATASET.toString());

    deleteProperty(SHARED_TYPE_PROPERTY_URN);
    syncAfterWrite();

    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 0);
  }

  @Test
  public void testHardDeletingASoftDeletedPropertyRemovesItsEdges() throws Exception {
    ElasticSearchGraphService statusGraphService = buildGraphService(graphStatusConfiguration());
    UpdateGraphIndicesService statusUpdateService =
        UpdateGraphIndicesService.withService(statusGraphService);
    OperationContext includeSoftDeleted =
        opContext.withSearchFlags(flags -> flags.setIncludeSoftDeleted(true));
    assign(statusUpdateService, SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString());
    syncAfterWrite();
    statusGraphService.setEdgeStatus(opContext, REL_PROPERTY_URN, true, EdgeUrnType.values());
    syncAfterWrite();
    assertEquals(
        findRelated(statusGraphService, opContext, SOURCE_DATASET, RelationshipDirection.OUTGOING)
            .getTotal(),
        0);
    assertEquals(
        findRelated(
                statusGraphService,
                includeSoftDeleted,
                SOURCE_DATASET,
                RelationshipDirection.OUTGOING)
            .getTotal(),
        1);

    deleteProperty(statusUpdateService, REL_PROPERTY_URN);
    syncAfterWrite();

    assertEquals(
        findRelated(
                statusGraphService,
                includeSoftDeleted,
                SOURCE_DATASET,
                RelationshipDirection.OUTGOING)
            .getTotal(),
        0);
  }

  @Test
  public void testForcedReindexReplacesStalePropertyEdgesAndKeepsNativeOnes() throws Exception {
    Urn staleDest =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,sp_graph.stale,PROD)");
    Urn nativeDest =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,sp_graph.native,PROD)");
    graphService.addEdge(opContext, propertyEdge(SOURCE_DATASET, staleDest));
    graphService.addEdge(
        opContext,
        new Edge(
            SOURCE_DATASET, nativeDest, REL_PROPERTY_URN.toString(), null, null, null, null, null));
    syncAfterWrite();
    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 2);

    updateService.handleChangeEvent(
        opContext, forced(assignment(SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString())));
    syncAfterWrite();

    assertEquals(
        findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getEntities().stream()
            .map(RelatedEntity::getUrn)
            .collect(Collectors.toSet()),
        Set.of(DEST_DATASET.toString(), nativeDest.toString()));
  }

  @Test
  public void testForcedReindexRemovesAStaleEdgeToASoftDeletedEntity() throws Exception {
    ElasticSearchGraphService statusGraphService = buildGraphService(graphStatusConfiguration());
    UpdateGraphIndicesService statusUpdateService =
        UpdateGraphIndicesService.withService(statusGraphService);
    OperationContext includeSoftDeleted =
        opContext.withSearchFlags(flags -> flags.setIncludeSoftDeleted(true));
    Urn staleDest =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,sp_graph.stale,PROD)");
    statusGraphService.addEdge(opContext, propertyEdge(SOURCE_DATASET, staleDest));
    syncAfterWrite();
    statusGraphService.setEdgeStatus(opContext, staleDest, true, EdgeUrnType.values());
    syncAfterWrite();
    assertEquals(
        findRelated(
                statusGraphService,
                includeSoftDeleted,
                SOURCE_DATASET,
                RelationshipDirection.OUTGOING)
            .getTotal(),
        1);

    statusUpdateService.handleChangeEvent(
        opContext, forced(assignment(SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString())));
    syncAfterWrite();

    RelatedEntitiesResult remaining =
        findRelated(
            statusGraphService, includeSoftDeleted, SOURCE_DATASET, RelationshipDirection.OUTGOING);
    assertEquals(remaining.getTotal(), 1);
    assertEquals(remaining.getEntities().get(0).getUrn(), DEST_DATASET.toString());
  }

  @Test
  public void testForcedReindexKeepsACurrentEdgeToASoftDeletedEntityHidden() throws Exception {
    ElasticSearchGraphService statusGraphService = buildGraphService(graphStatusConfiguration());
    UpdateGraphIndicesService statusUpdateService =
        UpdateGraphIndicesService.withService(statusGraphService);
    OperationContext includeSoftDeleted =
        opContext.withSearchFlags(flags -> flags.setIncludeSoftDeleted(true));
    assign(statusUpdateService, SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString());
    syncAfterWrite();
    statusGraphService.setEdgeStatus(opContext, DEST_DATASET, true, EdgeUrnType.values());
    syncAfterWrite();

    statusUpdateService.handleChangeEvent(
        opContext, forced(assignment(SOURCE_DATASET, REL_PROPERTY_URN, DEST_DATASET.toString())));
    syncAfterWrite();

    assertEquals(
        findRelated(statusGraphService, opContext, SOURCE_DATASET, RelationshipDirection.OUTGOING)
            .getTotal(),
        0);
    assertEquals(
        findRelated(
                statusGraphService,
                includeSoftDeleted,
                SOURCE_DATASET,
                RelationshipDirection.OUTGOING)
            .getTotal(),
        1);
  }

  @Test
  public void testNonRelationshipAndNonUrnPropertiesProduceNoEdge() throws Exception {
    // URN-valued but isRelationship == false -> no edge
    assign(SOURCE_DATASET, NON_REL_PROPERTY_URN, DEST_DATASET.toString());
    // String-valued (non-URN) -> no edge
    assign(SOURCE_DATASET, STRING_PROPERTY_URN, "just-a-string");
    syncAfterWrite();

    assertEquals(findRelated(SOURCE_DATASET, RelationshipDirection.OUTGOING).getTotal(), 0);
  }

  private void assign(Urn entityUrn, Urn propertyUrn, String value) {
    assign(updateService, entityUrn, propertyUrn, value);
  }

  private void assign(
      UpdateGraphIndicesService service, Urn entityUrn, Urn propertyUrn, String value) {
    service.handleChangeEvent(opContext, assignment(entityUrn, propertyUrn, value));
  }

  /** An edge the governedBy property would write, as if left behind by a missed removal. */
  private static Edge propertyEdge(Urn source, Urn destination) {
    return new Edge(
        source,
        destination,
        REL_TYPE_URN.toString(),
        null,
        null,
        null,
        null,
        Map.of(
            StructuredPropertyGraphEdgeExtractor.EDGE_SOURCE_PROPERTY,
            StructuredPropertyGraphEdgeExtractor.EDGE_SOURCE_VALUE),
        REL_PROPERTY_URN,
        null);
  }

  /** The event as restore indices sends it. */
  private static MetadataChangeLog forced(MetadataChangeLog event) {
    return event.setSystemMetadata(
        new SystemMetadata().setProperties(new StringMap(Map.of(FORCE_INDEXING_KEY, "true"))));
  }

  private static MetadataChangeLog assignment(Urn entityUrn, Urn propertyUrn, String value) {
    return new MetadataChangeLog()
        .setChangeType(ChangeType.UPSERT)
        .setEntityType(entityUrn.getEntityType())
        .setEntityUrn(entityUrn)
        .setAspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
        .setAspect(GenericRecordUtils.serializeAspect(singleAssignment(propertyUrn, value)));
  }

  private void deleteProperty(Urn propertyUrn) {
    deleteProperty(updateService, propertyUrn);
  }

  private void deleteProperty(UpdateGraphIndicesService service, Urn propertyUrn) {
    service.handleChangeEvent(
        opContext,
        new MetadataChangeLog()
            .setChangeType(ChangeType.DELETE)
            .setEntityType(STRUCTURED_PROPERTY_ENTITY_NAME)
            .setEntityUrn(propertyUrn)
            .setAspectName(STRUCTURED_PROPERTY_KEY_ASPECT_NAME));
  }

  private void clear(Urn entityUrn, Urn propertyUrn, String previousValue) {
    StructuredProperties previous = singleAssignment(propertyUrn, previousValue);
    updateService.handleChangeEvent(
        opContext,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType(entityUrn.getEntityType())
            .setEntityUrn(entityUrn)
            .setAspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
            .setPreviousAspectValue(GenericRecordUtils.serializeAspect(previous))
            .setAspect(
                GenericRecordUtils.serializeAspect(
                    new StructuredProperties()
                        .setProperties(new StructuredPropertyValueAssignmentArray()))));
  }

  private static StructuredProperties singleAssignment(Urn propertyUrn, String value) {
    StructuredPropertyValueAssignment assignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrn)
            .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(value)));
    return new StructuredProperties()
        .setProperties(new StructuredPropertyValueAssignmentArray(assignment));
  }

  private RelatedEntitiesResult findRelated(Urn urn, RelationshipDirection direction) {
    return findRelated(graphService, opContext, urn, direction);
  }

  private RelatedEntitiesResult findRelated(
      ElasticSearchGraphService service,
      OperationContext context,
      Urn urn,
      RelationshipDirection direction) {
    // Match both the relationshipType URN (stamped on materialized structured-property edges) and
    // the structured-property URN (used by the native-edge collision test below).
    return service.findRelatedEntities(
        context,
        null,
        newFilter(Collections.singletonMap("urn", urn.toString())),
        null,
        EMPTY_FILTER,
        Set.of(REL_TYPE_URN.toString(), REL_PROPERTY_URN.toString()),
        newRelationshipFilter(EMPTY_FILTER, direction),
        0,
        100);
  }

  private void syncAfterWrite() throws Exception {
    SearchTestUtils.syncAfterWrite(getBulkProcessor());
  }

  @Nonnull
  private ElasticSearchGraphService buildGraphService() {
    return buildGraphService(getElasticSearchConfiguration());
  }

  /** The test configuration with soft-delete tracking on graph edges turned on. */
  @Nonnull
  private ElasticSearchConfiguration graphStatusConfiguration() {
    ElasticSearchConfiguration base = getElasticSearchConfiguration();
    return base.toBuilder()
        .search(
            base.getSearch().toBuilder()
                .graph(base.getSearch().getGraph().toBuilder().graphStatusEnabled(true).build())
                .build())
        .build();
  }

  @Nonnull
  private ElasticSearchGraphService buildGraphService(
      @Nonnull ElasticSearchConfiguration configuration) {
    ESGraphQueryDAO readDAO =
        new ESGraphQueryDAO(getSearchClient(), TEST_GRAPH_SERVICE_CONFIG, configuration, null);
    ESGraphWriteDAO writeDAO =
        new ESGraphWriteDAO(
            indexConvention, getBulkProcessor(), 1, configuration.getSearch().getGraph());
    return new ElasticSearchGraphService(
        new LineageRegistry(opContext.getEntityRegistry()),
        getBulkProcessor(),
        indexConvention,
        writeDAO,
        readDAO,
        getIndexBuilder(),
        "MD5");
  }

  /**
   * Aspect retriever returning structured-property definitions/settings for the test property URNs.
   * {@link com.linkedin.metadata.service.StructuredPropertyGraphEdgeExtractor} resolves these to
   * decide which assignments become edges.
   */
  @Nonnull
  private AspectRetriever buildAspectRetriever() {
    final EntityRegistry entityRegistry = buildEntityRegistry();

    final Map<Urn, Map<String, Aspect>> store = new HashMap<>();
    store.put(
        REL_PROPERTY_URN,
        Map.of(
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            new Aspect(urnDefinition().data()),
            STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
            new Aspect(
                new StructuredPropertySettings()
                    .setIsRelationship(true)
                    .setRelationshipType(REL_TYPE_URN)
                    .data())));
    store.put(
        SHARED_TYPE_PROPERTY_URN,
        Map.of(
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            new Aspect(urnDefinition().data()),
            STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
            new Aspect(
                new StructuredPropertySettings()
                    .setIsRelationship(true)
                    .setRelationshipType(REL_TYPE_URN)
                    .data())));
    store.put(
        NON_REL_PROPERTY_URN,
        Map.of(
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            new Aspect(urnDefinition().data()),
            STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
            new Aspect(new StructuredPropertySettings().setIsRelationship(false).data())));
    store.put(
        STRING_PROPERTY_URN,
        Map.of(
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            new Aspect(stringDefinition().data()),
            STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
            new Aspect(
                new StructuredPropertySettings()
                    .setIsRelationship(true)
                    .setRelationshipType(REL_TYPE_URN)
                    .data())));

    return new AspectRetriever() {
      @Nonnull
      @Override
      public Map<Urn, Map<String, Aspect>> getLatestAspectObjects(
          @Nonnull com.datahub.context.OperationFingerprint context,
          Set<Urn> urns,
          Set<String> aspectNames) {
        final Map<Urn, Map<String, Aspect>> result = new HashMap<>();
        for (Urn urn : urns) {
          final Map<String, Aspect> aspects = store.get(urn);
          if (aspects != null) {
            final Map<String, Aspect> filtered = new HashMap<>();
            aspectNames.forEach(
                name -> {
                  if (aspects.containsKey(name)) {
                    filtered.put(name, aspects.get(name));
                  }
                });
            result.put(urn, filtered);
          }
        }
        return result;
      }

      @Nonnull
      @Override
      public Map<Urn, Map<String, com.linkedin.metadata.aspect.SystemAspect>>
          getLatestSystemAspects(
              @Nonnull com.datahub.context.OperationFingerprint context,
              Map<Urn, Set<String>> urnAspectNames) {
        return Collections.emptyMap();
      }

      @Nonnull
      @Override
      public Map<Urn, Boolean> entityExists(
          @Nonnull com.datahub.context.OperationFingerprint context, Set<Urn> urns) {
        return Collections.emptyMap();
      }

      @Nonnull
      @Override
      public EntityRegistry getEntityRegistry() {
        return entityRegistry;
      }
    };
  }

  private static StructuredPropertyDefinition urnDefinition() {
    return new StructuredPropertyDefinition()
        .setQualifiedName("governedBy")
        .setValueType(URN_DATA_TYPE)
        .setEntityTypes(new com.linkedin.common.UrnArray(ENTITY_TYPE_DATASET));
  }

  private static StructuredPropertyDefinition stringDefinition() {
    return new StructuredPropertyDefinition()
        .setQualifiedName("aStringProperty")
        .setValueType(STRING_DATA_TYPE)
        .setEntityTypes(new com.linkedin.common.UrnArray(ENTITY_TYPE_DATASET));
  }

  @Nonnull
  private static EntityRegistry buildEntityRegistry() {
    ConfigEntityRegistry configEntityRegistry =
        new ConfigEntityRegistry(
            StructuredPropertyGraphEdgeTestBase.class
                .getClassLoader()
                .getResourceAsStream("entity-registry.yml"));
    try {
      return new MergedEntityRegistry(SnapshotEntityRegistry.getInstance())
          .apply(configEntityRegistry);
    } catch (EntityRegistryException e) {
      throw new RuntimeException(e);
    }
  }
}
