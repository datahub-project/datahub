package com.linkedin.metadata.service;

import static com.linkedin.metadata.Constants.CONTAINER_ENTITY_NAME;
import static com.linkedin.metadata.Constants.FORCE_INDEXING_KEY;
import static com.linkedin.metadata.search.utils.QueryUtils.createRelationshipFilter;
import static com.linkedin.metadata.search.utils.QueryUtils.newRelationshipFilter;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionType;
import com.linkedin.assertion.CustomAssertionInfo;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.FabricType;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.Status;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.UrnArray;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.CorpuserUrn;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.container.Container;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataproduct.DataProductAssociation;
import com.linkedin.dataproduct.DataProductAssociationArray;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.dataset.DatasetLineageType;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.dataset.FineGrainedLineage;
import com.linkedin.dataset.FineGrainedLineageArray;
import com.linkedin.dataset.FineGrainedLineageDownstreamType;
import com.linkedin.dataset.FineGrainedLineageUpstreamType;
import com.linkedin.dataset.Upstream;
import com.linkedin.dataset.UpstreamArray;
import com.linkedin.dataset.UpstreamLineage;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.EdgeUrnType;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.TestEntityRegistry;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.graph.GraphFilters;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.elastic.ESGraphQueryDAO;
import com.linkedin.metadata.graph.elastic.ESGraphWriteDAO;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.RelationshipFilter;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.mxe.GenericAspect;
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
import java.net.URISyntaxException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import org.mockito.ArgumentCaptor;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.script.Script;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.Test;

public class UpdateGraphIndicesServiceTest {
  private static final Urn SNAPSHOT_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,snapshot_source~1,PROD)");

  private static final Urn DATASET_SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,orders~1,PROD)");
  private static final Urn LIVE_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)");
  private static final Urn DATA_PRODUCT_SNAPSHOT = UrnUtils.getUrn("urn:li:dataProduct:sales~1");
  private static final Urn ASSERTION_SNAPSHOT = UrnUtils.getUrn("urn:li:assertion:row_count~1");
  private static final Urn OWN_COLUMN =
      UrnUtils.getUrn("urn:li:schemaField:(" + SNAPSHOT_URN + ",col_a)");
  private static final Urn HEAD_COLUMN =
      UrnUtils.getUrn(
          "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,snapshot_source,PROD),col_b)");

  private static final Urn BUSINESS_OWNER =
      UrnUtils.getUrn("urn:li:ownershipType:__system__business_owner");

  private static final Urn TEST_URN =
      UrnUtils.getUrn(
          "urn:li:dataset:(urn:li:dataPlatform:snowflake,long_tail_companions.adoption.pet_profiles,PROD)");
  private static final OperationContext TEST_OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private UpdateGraphIndicesService test;
  private ESBulkProcessor mockESBulkProcessor;
  private ESGraphWriteDAO mockWriteDAO;
  private ESGraphQueryDAO mockReadDAO;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeTest
  public void beforeTest() {
    EntityRegistry entityRegistry = new TestEntityRegistry();
    mockESBulkProcessor = mock(ESBulkProcessor.class);
    mockWriteDAO = mock(ESGraphWriteDAO.class);
    mockReadDAO = mock(ESGraphQueryDAO.class);

    test = new UpdateGraphIndicesService(graphService(entityRegistry));
  }

  private ElasticSearchGraphService graphService(EntityRegistry entityRegistry) {
    return new ElasticSearchGraphService(
        new LineageRegistry(entityRegistry),
        mockESBulkProcessor,
        IndexConventionImpl.noPrefix("md5", SearchTestUtils.DEFAULT_ENTITY_INDEX_CONFIGURATION),
        mockWriteDAO,
        mockReadDAO,
        mock(ESIndexBuilder.class),
        "md5");
  }

  /** A service in graph diff mode that reads snapshot policies from {@code rules}. */
  private UpdateGraphIndicesService serviceWithRules(VersionSnapshotRules rules) {
    return new UpdateGraphIndicesService(
        graphService(new TestEntityRegistry()), true, true, true, List.of(), rules);
  }

  private static VersionSnapshotRules rulesKeeping(String entityType, Set<String> relationships) {
    VersionSnapshotRules rules = mock(VersionSnapshotRules.class);
    when(rules.rule(entityType))
        .thenReturn(
            Optional.of(new SnapshotRule("id", Set.of(), null, Set.of("status"), relationships)));
    return rules;
  }

  @BeforeMethod
  public void beforeMethod() {
    reset(mockESBulkProcessor, mockWriteDAO, mockReadDAO);
  }

  @Test
  public void testStatusDeleteEvent() {
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.DELETE)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.STATUS_ASPECT_NAME));

    ArgumentCaptor<Script> scriptCaptor = ArgumentCaptor.forClass(Script.class);
    verify(mockWriteDAO, times(EdgeUrnType.values().length))
        .updateByQuery(
            any(OperationContext.class), scriptCaptor.capture(), any(QueryBuilder.class));

    scriptCaptor
        .getAllValues()
        .forEach(
            script ->
                assertEquals(
                    script.getParams().get("newValue").toString(),
                    "false",
                    "Status delete implies setting the removed status to false"));
  }

  @Test
  public void testStatusUpdateEvent() {
    GenericAspect removedTrue = GenericRecordUtils.serializeAspect(new Status().setRemoved(true));
    GenericAspect removedFalse = GenericRecordUtils.serializeAspect(new Status().setRemoved(false));

    // 1. no previous version
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.STATUS_ASPECT_NAME)
            .setAspect(removedTrue));
    ArgumentCaptor<Script> scriptCaptor = ArgumentCaptor.forClass(Script.class);
    verify(mockWriteDAO, times(EdgeUrnType.values().length))
        .updateByQuery(
            any(OperationContext.class), scriptCaptor.capture(), any(QueryBuilder.class));
    scriptCaptor
        .getAllValues()
        .forEach(script -> assertEquals(script.getParams().get("newValue").toString(), "true"));

    // 2. differing previous version
    reset(mockWriteDAO);
    scriptCaptor = ArgumentCaptor.forClass(Script.class);
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.STATUS_ASPECT_NAME)
            .setPreviousAspectValue(removedTrue)
            .setAspect(removedFalse));
    verify(mockWriteDAO, times(EdgeUrnType.values().length))
        .updateByQuery(
            any(OperationContext.class), scriptCaptor.capture(), any(QueryBuilder.class));
    scriptCaptor
        .getAllValues()
        .forEach(script -> assertEquals(script.getParams().get("newValue").toString(), "false"));

    // 3. RESTATE with no difference
    reset(mockWriteDAO);
    scriptCaptor = ArgumentCaptor.forClass(Script.class);
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.RESTATE)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.STATUS_ASPECT_NAME)
            .setPreviousAspectValue(removedTrue)
            .setAspect(removedTrue));
    verify(mockWriteDAO, times(EdgeUrnType.values().length))
        .updateByQuery(
            any(OperationContext.class), scriptCaptor.capture(), any(QueryBuilder.class));
    scriptCaptor
        .getAllValues()
        .forEach(script -> assertEquals(script.getParams().get("newValue").toString(), "true"));
  }

  @Test
  public void testStatusNoOpEvent() {
    // 1. non status aspect
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.DATASET_PROPERTIES_ASPECT_NAME)
            .setAspect(GenericRecordUtils.serializeAspect(new DatasetProperties())));

    // 2. no change in status
    GenericAspect statusAspect = GenericRecordUtils.serializeAspect(new Status().setRemoved(true));
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.STATUS_ASPECT_NAME)
            .setPreviousAspectValue(statusAspect)
            .setAspect(statusAspect));

    verifyNoInteractions(mockWriteDAO);
  }

  @Test
  public void testMissingAspectGraphDelete() {
    // Test deleting a null aspect
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.DELETE)
            .setEntityType(TEST_URN.getEntityType())
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.CONTAINER_ASPECT_NAME));

    // For missing aspects, verify no writes
    verifyNoInteractions(mockWriteDAO);
  }

  @Test
  public void testNodeGraphDelete() {
    Urn containerUrn = UrnUtils.getUrn("urn:li:container:foo");

    // Test deleting container entity
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.DELETE)
            .setEntityType(CONTAINER_ENTITY_NAME)
            .setEntityUrn(containerUrn)
            .setAspectName(Constants.CONTAINER_KEY_ASPECT_NAME));

    // Delete all outgoing edges of this entity
    verify(mockWriteDAO, times(1))
        .deleteByQuery(
            eq(TEST_OP_CONTEXT),
            eq(
                GraphFilters.from(
                    createUrnFilter(containerUrn),
                    Set.of(),
                    new RelationshipFilter().setDirection(RelationshipDirection.OUTGOING))));

    // Delete all incoming edges of this entity
    verify(mockWriteDAO, times(1))
        .deleteByQuery(
            eq(TEST_OP_CONTEXT),
            eq(
                GraphFilters.from(
                    createUrnFilter(containerUrn),
                    Set.of(),
                    new RelationshipFilter().setDirection(RelationshipDirection.INCOMING))));

    // Delete all edges where this entity is a lifecycle owner
    verify(mockWriteDAO, times(1))
        .deleteByQuery(eq(TEST_OP_CONTEXT), eq(GraphFilters.ALL), eq(containerUrn.toString()));
  }

  @Test
  public void testContainerDelete() {
    Urn containerUrn = UrnUtils.getUrn("urn:li:container:foo");

    // Test deleting a container aspect
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.DELETE)
            .setEntityType(TEST_URN.getEntityType())
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.CONTAINER_ASPECT_NAME)
            .setPreviousAspectValue(
                GenericRecordUtils.serializeAspect(new Container().setContainer(containerUrn))));

    // For container aspects, verify that only edges are removed in both cases
    verify(mockWriteDAO, times(1))
        .deleteByQuery(
            eq(TEST_OP_CONTEXT),
            eq(
                GraphFilters.from(
                    createUrnFilter(TEST_URN),
                    Set.of("IsPartOf"),
                    createRelationshipFilter(
                        new Filter().setOr(new ConjunctiveCriterionArray()),
                        RelationshipDirection.OUTGOING))));
  }

  @Test
  public void testStrictHandlingDiffRemovesARemovedOwnersEdges() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    test.setGraphDiffMode(true);
    Urn alice = UrnUtils.getUrn("urn:li:corpuser:alice");
    Urn bob = UrnUtils.getUrn("urn:li:corpuser:bob");

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        ownershipEvent(ChangeType.UPSERT, ownership(alice))
            .setPreviousAspectValue(GenericRecordUtils.serializeAspect(ownership(alice, bob))));

    ArgumentCaptor<String> removed = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, times(1)).deleteDocument(eq(TEST_OP_CONTEXT), removed.capture());
    assertEquals(removed.getValue(), ownedByDocId(bob));
    verify(mockWriteDAO, never()).deleteByQuery(any(), any());
  }

  @Test
  public void testStrictHandlingDiffsAgainstTheUnvalidatedPrevious() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    test.setGraphDiffMode(true);
    Urn alice = UrnUtils.getUrn("urn:li:corpuser:alice");
    Urn bob = UrnUtils.getUrn("urn:li:corpuser:bob");

    test.handleChangeEventWithUnvalidatedPrevious(
        TEST_OP_CONTEXT,
        ownershipEvent(ChangeType.UPSERT, ownership(alice)),
        ownership(alice, bob));

    ArgumentCaptor<String> removed = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, times(1)).deleteDocument(eq(TEST_OP_CONTEXT), removed.capture());
    assertEquals(removed.getValue(), ownedByDocId(bob));
  }

  @Test
  public void testStrictHandlingDeleteRemovesEveryEdgeOfTheTypes() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        ownershipEvent(ChangeType.DELETE, null)
            .setPreviousAspectValue(
                GenericRecordUtils.serializeAspect(
                    ownership(UrnUtils.getUrn("urn:li:corpuser:alice")))));

    verify(mockWriteDAO, times(1))
        .deleteByQuery(
            eq(TEST_OP_CONTEXT),
            eq(
                GraphFilters.from(
                    createUrnFilter(TEST_URN),
                    Set.of("OwnedBy", "ownershipType"),
                    createRelationshipFilter(
                        new Filter().setOr(new ConjunctiveCriterionArray()),
                        RelationshipDirection.OUTGOING))));
  }

  @Test
  public void testStrictHandlingNeverChecksForUnknownReferences() {
    // With tolerance off the stored value isn't read again, for any aspect.
    UnknownDataHandling handling = spy(StrictHandling.INSTANCE);
    UnknownDataHandlingsForTests.use(handling);

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        ownershipEvent(ChangeType.UPSERT, ownership(UrnUtils.getUrn("urn:li:corpuser:alice"))));

    verify(handling, never()).aspectReferencesUnknownEntityType(any(), any());
  }

  @Test
  public void testUpdateGraphServiceDiffWithSubtractiveDifference() throws URISyntaxException {
    // Enable diff mode
    test.setGraphDiffMode(true);

    // Create upstream lineage with 2 upstreams initially
    Urn upstream1 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,upstream1,PROD)");
    Urn upstream2 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,upstream2,PROD)");

    UpstreamArray upstreamArray = new UpstreamArray();
    upstreamArray.add(createUpstream(upstream1));
    upstreamArray.add(createUpstream(upstream2));

    UpstreamLineage oldUpstreamLineage = new UpstreamLineage().setUpstreams(upstreamArray);
    GenericAspect oldAspect = GenericRecordUtils.serializeAspect(oldUpstreamLineage);

    // New upstream lineage with only 1 upstream (removing upstream2)
    UpstreamArray newUpstreamArray = new UpstreamArray();
    newUpstreamArray.add(createUpstream(upstream1));

    UpstreamLineage newUpstreamLineage = new UpstreamLineage().setUpstreams(newUpstreamArray);
    GenericAspect newAspect = GenericRecordUtils.serializeAspect(newUpstreamLineage);

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.UPSTREAM_LINEAGE_ASPECT_NAME)
            .setPreviousAspectValue(oldAspect)
            .setAspect(newAspect));

    // Verify that deleteDocument was called for the removed edge
    ArgumentCaptor<String> docIdCaptor = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, times(1))
        .deleteDocument(any(OperationContext.class), docIdCaptor.capture());

    String docId = docIdCaptor.getValue();
    // The doc ID should contain hash of the edge including source and destination
    assertNotNull(docId);
  }

  @Test
  public void testDiffKeepsEdgesToEntityTypesFromANewerVersion() {
    // After a rollback, the stored ownership still holds an owner of an entity type only the newer
    // version registered. Indexing drops that reference from the new aspect; it must drop it from
    // the previous aspect too, or the diff reads it as removed and deletes the newer version's
    // edge.
    test.setGraphDiffMode(true);
    Urn alice = UrnUtils.getUrn("urn:li:corpuser:alice");
    Urn carol = UrnUtils.getUrn("urn:li:corpuser:carol");
    Urn bot = UrnUtils.getUrn("urn:li:entityFromNewerBuild:bot1");

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.OWNERSHIP_ASPECT_NAME)
            .setPreviousAspectValue(GenericRecordUtils.serializeAspect(ownership(alice, bot)))
            .setAspect(GenericRecordUtils.serializeAspect(ownership(alice, bot, carol))));

    verify(mockWriteDAO, never()).deleteDocument(any(OperationContext.class), any());
  }

  @Test
  public void testUnvalidatedPreviousIsDiffedWithoutRemovingTheNewerVersionsEdges() {
    // The previous value holds an owner type only a newer version defines, so the event comes
    // without it and the graph diffs against it as deserialized here: alice's edge is removed,
    // carol's added, and the newer version's owner keeps its edge.
    test.setGraphDiffMode(true);
    Urn alice = UrnUtils.getUrn("urn:li:corpuser:alice");
    Urn carol = UrnUtils.getUrn("urn:li:corpuser:carol");
    Urn bot = UrnUtils.getUrn("urn:li:entityFromNewerBuild:bot1");

    test.handleChangeEventWithUnvalidatedPrevious(
        TEST_OP_CONTEXT,
        ownershipEvent(ChangeType.UPSERT, ownership(carol, bot)),
        withNewerOwnerType(ownership(alice, bot)));

    ArgumentCaptor<String> removed = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, atLeastOnce()).deleteDocument(eq(TEST_OP_CONTEXT), removed.capture());
    ArgumentCaptor<String> written = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, atLeastOnce())
        .upsertDocument(eq(TEST_OP_CONTEXT), written.capture(), any());
    assertEquals(removed.getAllValues(), List.of(ownedByDocId(alice)));
    assertTrue(written.getAllValues().contains(ownedByDocId(carol)));
    assertFalse(written.getAllValues().contains(ownedByDocId(alice)));
    assertFalse(written.getAllValues().contains(ownedByDocId(bot)));
    verify(mockWriteDAO, never())
        .deleteByQuery(any(OperationContext.class), any(GraphFilters.class));
  }

  @Test
  public void testUnreadablePreviousReplacesTheNewValuesEdges() {
    // Even in diff mode, an upsert with no previous value to diff against replaces the edges of the
    // new value's relationship types, so the edges of the value it replaced don't stay behind.
    test.setGraphDiffMode(true);

    test.handleChangeEventWithUnvalidatedPrevious(
        TEST_OP_CONTEXT,
        ownershipEvent(ChangeType.UPSERT, ownership(UrnUtils.getUrn("urn:li:corpuser:carol"))),
        null);

    GraphFilters deleted = deletedByQuery();
    assertEquals(deleted.getSourceEntityFilter(), createUrnFilter(TEST_URN));
    assertEquals(deleted.getRelationshipTypes(), Set.of("OwnedBy", "ownershipType"));
    assertEquals(deleted.getRelationshipDirection(), RelationshipDirection.OUTGOING);
    assertOnlyKnownDestinations(deleted);
  }

  @Test
  public void testNonDiffOfAnAspectStrippedOnReadKeepsEdgesToEntityTypesFromANewerVersion() {
    // Restore indices reads the stored row through the read strip, so its MCL no longer holds the
    // newer version's owner while the index still has that owner's edge. The replace must still
    // leave edges to unknown types alone, matching known types also in lower case.
    test.handleChangeEvent(
        TEST_OP_CONTEXT, forceIndexing(ownership(UrnUtils.getUrn("urn:li:corpuser:alice"))));

    GraphFilters deleted = deletedByQuery();
    assertOnlyKnownDestinations(deleted);
    assertTrue(
        deleted
            .getRelationshipFilter()
            .getOr()
            .get(0)
            .getAnd()
            .get(0)
            .getValues()
            .contains("datajob"));
  }

  @Test
  public void testNonDiffKeepsEdgesToEntityTypesFromANewerVersion() {
    // Restore indices replays the stored ownership, which still holds an owner of an entity type
    // only the newer version registered. The replace deletes and re-adds only the edges to known
    // types, so the newer version's edge stays.
    Urn alice = UrnUtils.getUrn("urn:li:corpuser:alice");
    Urn bot = UrnUtils.getUrn("urn:li:entityFromNewerBuild:bot1");

    test.handleChangeEvent(TEST_OP_CONTEXT, forceIndexing(ownership(alice, bot)));

    assertOnlyKnownDestinations(deletedByQuery());
    ArgumentCaptor<String> written = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, atLeastOnce())
        .upsertDocument(eq(TEST_OP_CONTEXT), written.capture(), any());
    assertTrue(written.getAllValues().contains(ownedByDocId(alice)));
    assertFalse(written.getAllValues().contains(ownedByDocId(bot)));
  }

  @Test
  public void testNonDiffKeepsTheKnownEdgesOfANewerVersionsElement() {
    // The newer version's owner element also holds a known ownership type. Its type edge is
    // deleted by the replace, so it must be added back from the aspect as stored.
    Urn bot = UrnUtils.getUrn("urn:li:entityFromNewerBuild:bot1");

    test.handleChangeEvent(TEST_OP_CONTEXT, forceIndexing(ownershipWithType(bot, BUSINESS_OWNER)));

    ArgumentCaptor<String> written = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, atLeastOnce())
        .upsertDocument(eq(TEST_OP_CONTEXT), written.capture(), any());
    assertEquals(written.getAllValues(), List.of(ownershipTypeDocId(BUSINESS_OWNER)));
  }

  @Test
  public void testDiffRemovesTheKnownEdgesOfARemovedNewerVersionElement() {
    // The newer version's MCL removes its owner. The owner's own edge stays, as for every edge to
    // a type this version doesn't know, but the owner's known type edge is removed.
    test.setGraphDiffMode(true);
    Urn bot = UrnUtils.getUrn("urn:li:entityFromNewerBuild:bot1");

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.OWNERSHIP_ASPECT_NAME)
            .setPreviousAspectValue(
                GenericRecordUtils.serializeAspect(ownershipWithType(bot, BUSINESS_OWNER)))
            .setAspect(GenericRecordUtils.serializeAspect(ownership())));

    ArgumentCaptor<String> removed = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, atLeastOnce()).deleteDocument(eq(TEST_OP_CONTEXT), removed.capture());
    assertEquals(removed.getAllValues(), List.of(ownershipTypeDocId(BUSINESS_OWNER)));
  }

  @Test
  public void testDiffKeepsTheKnownEdgesOfAKeptNewerVersionElement() {
    // A write on this version keeps the newer version's stored owner. Building the item drops that
    // owner from the new value; the diff must not read its type edge as removed.
    test.setGraphDiffMode(true);
    Urn alice = UrnUtils.getUrn("urn:li:corpuser:alice");
    Urn bot = UrnUtils.getUrn("urn:li:entityFromNewerBuild:bot1");
    Ownership kept = ownershipWithType(bot, BUSINESS_OWNER);
    Ownership updated = ownershipWithType(bot, BUSINESS_OWNER);
    updated.getOwners().add(0, new Owner().setOwner(alice).setType(OwnershipType.DATAOWNER));

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.OWNERSHIP_ASPECT_NAME)
            .setPreviousAspectValue(GenericRecordUtils.serializeAspect(kept))
            .setAspect(GenericRecordUtils.serializeAspect(updated)));

    verify(mockWriteDAO, never()).deleteDocument(any(OperationContext.class), any());
    ArgumentCaptor<String> written = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, atLeastOnce())
        .upsertDocument(eq(TEST_OP_CONTEXT), written.capture(), any());
    assertTrue(written.getAllValues().contains(ownedByDocId(alice)));
    assertFalse(written.getAllValues().contains(ownedByDocId(bot)));
  }

  @Test
  public void testStrictHandlingNonDiffReplacesEveryEdgeOfTheTypes() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    test.handleChangeEvent(
        TEST_OP_CONTEXT, forceIndexing(ownership(UrnUtils.getUrn("urn:li:corpuser:alice"))));

    assertEquals(
        deletedByQuery().getRelationshipFilter(),
        newRelationshipFilter(
            new Filter().setOr(new ConjunctiveCriterionArray()), RelationshipDirection.OUTGOING));
  }

  @Test
  public void testAnAspectWithoutEdgesIsNotReadAgainForUnknownReferences() {
    // Only an aspect that can yield edges is re-read from the MCL and checked for references to
    // entity types this version doesn't know.
    UnknownDataHandling handling = spy(TolerantHandling.INSTANCE);
    UnknownDataHandlingsForTests.use(handling);

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.DATASET_PROPERTIES_ASPECT_NAME)
            .setAspect(GenericRecordUtils.serializeAspect(new DatasetProperties())));
    verify(handling, never()).aspectReferencesUnknownEntityType(any(), any());

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        ownershipEvent(ChangeType.UPSERT, ownership(UrnUtils.getUrn("urn:li:corpuser:alice"))));
    verify(handling, atLeastOnce()).aspectReferencesUnknownEntityType(any(), any());
  }

  @Test
  public void testEveryNonDiffReplaceMatchesEveryRegistryType() {
    // The destination types come from the registry, not the event, so each replace matches the
    // same ones whatever its edges.
    test.handleChangeEvent(
        TEST_OP_CONTEXT, forceIndexing(ownership(UrnUtils.getUrn("urn:li:corpuser:alice"))));
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        forceIndexing(ownershipWithType(UrnUtils.getUrn("urn:li:corpGroup:team"), BUSINESS_OWNER)));

    ArgumentCaptor<GraphFilters> deleted = ArgumentCaptor.forClass(GraphFilters.class);
    verify(mockWriteDAO, times(2)).deleteByQuery(eq(TEST_OP_CONTEXT), deleted.capture());
    List<List<String>> destinationTypes =
        deleted.getAllValues().stream()
            .map(filters -> filters.getRelationshipFilter().getOr().get(0).getAnd().get(0))
            .map(Criterion::getValues)
            .map(List::copyOf)
            .toList();
    assertEquals(destinationTypes.get(1), destinationTypes.get(0));
    assertTrue(destinationTypes.get(0).containsAll(List.of("corpuser", "dataJob", "datajob")));
  }

  private GraphFilters deletedByQuery() {
    ArgumentCaptor<GraphFilters> deleted = ArgumentCaptor.forClass(GraphFilters.class);
    verify(mockWriteDAO, times(1)).deleteByQuery(eq(TEST_OP_CONTEXT), deleted.capture());
    return deleted.getValue();
  }

  /** The delete matches only destinations of entity types this registry knows. */
  private static void assertOnlyKnownDestinations(final GraphFilters deleted) {
    Criterion destinationTypes = deleted.getRelationshipFilter().getOr().get(0).getAnd().get(0);
    assertEquals(destinationTypes.getField(), "destination.entityType");
    assertTrue(destinationTypes.getValues().contains("corpuser"));
    assertTrue(destinationTypes.getValues().contains("ownershipType"));
    assertFalse(destinationTypes.getValues().contains("entityFromNewerBuild"));
  }

  private static MetadataChangeLog forceIndexing(final Ownership aspect) {
    com.linkedin.mxe.SystemMetadata systemMetadata = new com.linkedin.mxe.SystemMetadata();
    com.linkedin.data.template.StringMap properties = new com.linkedin.data.template.StringMap();
    properties.put(Constants.FORCE_INDEXING_KEY, "true");
    systemMetadata.setProperties(properties);
    return ownershipEvent(ChangeType.UPSERT, aspect).setSystemMetadata(systemMetadata);
  }

  @Test
  public void testDeleteRemovesTheEdgesOfTheUnvalidatedPrevious() {
    test.handleChangeEventWithUnvalidatedPrevious(
        TEST_OP_CONTEXT,
        ownershipEvent(ChangeType.DELETE, null),
        withNewerOwnerType(ownership(UrnUtils.getUrn("urn:li:corpuser:alice"))));

    verify(mockWriteDAO, times(1))
        .deleteByQuery(
            eq(TEST_OP_CONTEXT),
            eq(
                GraphFilters.from(
                    createUrnFilter(TEST_URN),
                    Set.of("OwnedBy", "ownershipType"),
                    createRelationshipFilter(
                        new Filter().setOr(new ConjunctiveCriterionArray()),
                        RelationshipDirection.OUTGOING))));
  }

  private static MetadataChangeLog ownershipEvent(
      final ChangeType changeType, final Ownership aspect) {
    final MetadataChangeLog event =
        new MetadataChangeLog()
            .setChangeType(changeType)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.OWNERSHIP_ASPECT_NAME);
    return aspect == null ? event : event.setAspect(GenericRecordUtils.serializeAspect(aspect));
  }

  private static String ownedByDocId(final Urn owner) {
    return new Edge(TEST_URN, owner, "OwnedBy", null, null, null, null, null).toDocId("md5");
  }

  private static String ownershipTypeDocId(final Urn ownershipType) {
    return new Edge(TEST_URN, ownershipType, "ownershipType", null, null, null, null, null)
        .toDocId("md5");
  }

  private static Ownership ownershipWithType(final Urn owner, final Urn ownershipType) {
    Ownership ownership = ownership(owner);
    ownership.getOwners().get(0).setTypeUrn(ownershipType);
    return ownership;
  }

  /** The first owner gets an owner type only a newer version defines, as that version wrote it. */
  private static Ownership withNewerOwnerType(final Ownership ownership) {
    ownership.getOwners().get(0).data().put("type", "OWNER_TYPE_FROM_NEWER_BUILD");
    return ownership;
  }

  private static Ownership ownership(final Urn... owners) {
    final OwnerArray ownerArray = new OwnerArray();
    for (Urn owner : owners) {
      ownerArray.add(new Owner().setOwner(owner).setType(OwnershipType.DATAOWNER));
    }
    return new Ownership()
        .setOwners(ownerArray)
        .setLastModified(
            new com.linkedin.common.AuditStamp()
                .setTime(0L)
                .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")));
  }

  @Test
  public void testUpdateGraphServiceDiffWithAdditiveDifference() throws URISyntaxException {
    // Enable diff mode
    test.setGraphDiffMode(true);

    Urn upstream1 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,upstream1,PROD)");
    Urn upstream2 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,upstream2,PROD)");

    // Old upstream lineage with 1 upstream
    UpstreamArray oldUpstreamArray = new UpstreamArray();
    oldUpstreamArray.add(createUpstream(upstream1));

    UpstreamLineage oldUpstreamLineage = new UpstreamLineage().setUpstreams(oldUpstreamArray);
    GenericAspect oldAspect = GenericRecordUtils.serializeAspect(oldUpstreamLineage);

    // New upstream lineage with 2 upstreams (adding upstream2)
    UpstreamArray newUpstreamArray = new UpstreamArray();
    newUpstreamArray.add(createUpstream(upstream1));
    newUpstreamArray.add(createUpstream(upstream2));

    UpstreamLineage newUpstreamLineage = new UpstreamLineage().setUpstreams(newUpstreamArray);
    GenericAspect newAspect = GenericRecordUtils.serializeAspect(newUpstreamLineage);

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.UPSTREAM_LINEAGE_ASPECT_NAME)
            .setPreviousAspectValue(oldAspect)
            .setAspect(newAspect));

    // Verify that upsertDocument was called for the new edge
    ArgumentCaptor<String> docIdCaptor = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<String> documentCaptor = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, times(2))
        .upsertDocument(
            any(OperationContext.class), docIdCaptor.capture(), documentCaptor.capture());

    String docId = docIdCaptor.getValue();
    assertNotNull(docId);
  }

  @Test
  public void testUpdateGraphServiceDiffWithMergedEdges() throws URISyntaxException {
    // Enable diff mode
    test.setGraphDiffMode(true);

    Urn upstream1 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,upstream1,PROD)");

    // Create old upstream with one audit stamp
    AuditStamp oldAuditStamp = new AuditStamp().setActor(new CorpuserUrn("user1")).setTime(1000L);

    Upstream oldUpstream =
        new Upstream()
            .setDataset(DatasetUrn.createFromUrn(upstream1))
            .setType(DatasetLineageType.TRANSFORMED)
            .setAuditStamp(oldAuditStamp);

    UpstreamArray oldUpstreamArray = new UpstreamArray();
    oldUpstreamArray.add(oldUpstream);

    UpstreamLineage oldUpstreamLineage = new UpstreamLineage().setUpstreams(oldUpstreamArray);
    GenericAspect oldAspect = GenericRecordUtils.serializeAspect(oldUpstreamLineage);

    // Create new upstream with updated audit stamp (same upstream, different properties)
    AuditStamp newAuditStamp = new AuditStamp().setActor(new CorpuserUrn("user2")).setTime(2000L);

    Upstream newUpstream =
        new Upstream()
            .setDataset(DatasetUrn.createFromUrn(upstream1))
            .setType(DatasetLineageType.TRANSFORMED)
            .setAuditStamp(newAuditStamp);

    UpstreamArray newUpstreamArray = new UpstreamArray();
    newUpstreamArray.add(newUpstream);

    UpstreamLineage newUpstreamLineage = new UpstreamLineage().setUpstreams(newUpstreamArray);
    GenericAspect newAspect = GenericRecordUtils.serializeAspect(newUpstreamLineage);

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.UPSTREAM_LINEAGE_ASPECT_NAME)
            .setPreviousAspectValue(oldAspect)
            .setAspect(newAspect));

    // Verify that upsertDocument was called for the updated edge
    ArgumentCaptor<String> docIdCaptor = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<String> documentCaptor = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, times(1))
        .upsertDocument(
            any(OperationContext.class), docIdCaptor.capture(), documentCaptor.capture());

    String document = documentCaptor.getValue();
    // The updated document should contain the new audit stamp info
    assertTrue(document.contains("user2"));
    assertTrue(document.contains("2000"));
  }

  @Test
  public void testUpdateGraphServiceDiffWithAllThreeConditions() throws URISyntaxException {
    // Enable diff mode
    test.setGraphDiffMode(true);

    Urn upstream1 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,upstream1,PROD)");
    Urn upstream2 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,upstream2,PROD)");
    Urn upstream3 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,upstream3,PROD)");

    // Old: upstream1 (will be updated), upstream2 (will be removed)
    UpstreamArray oldUpstreamArray = new UpstreamArray();
    oldUpstreamArray.add(createUpstream(upstream1));
    oldUpstreamArray.add(createUpstream(upstream2));

    UpstreamLineage oldUpstreamLineage = new UpstreamLineage().setUpstreams(oldUpstreamArray);
    GenericAspect oldAspect = GenericRecordUtils.serializeAspect(oldUpstreamLineage);

    // New: upstream1 (updated with new timestamp), upstream3 (new)
    AuditStamp newAuditStamp =
        new AuditStamp().setActor(new CorpuserUrn("updatedUser")).setTime(3000L);

    Upstream updatedUpstream =
        new Upstream()
            .setDataset(DatasetUrn.createFromUrn(upstream1))
            .setType(DatasetLineageType.TRANSFORMED)
            .setAuditStamp(newAuditStamp);

    UpstreamArray newUpstreamArray = new UpstreamArray();
    newUpstreamArray.add(updatedUpstream);
    newUpstreamArray.add(createUpstream(upstream3));

    UpstreamLineage newUpstreamLineage = new UpstreamLineage().setUpstreams(newUpstreamArray);
    GenericAspect newAspect = GenericRecordUtils.serializeAspect(newUpstreamLineage);

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.UPSERT)
            .setEntityType("dataset")
            .setEntityUrn(TEST_URN)
            .setAspectName(Constants.UPSTREAM_LINEAGE_ASPECT_NAME)
            .setPreviousAspectValue(oldAspect)
            .setAspect(newAspect));

    // Verify all three operations occurred
    // 1 delete for upstream2 removal
    verify(mockWriteDAO, times(1)).deleteDocument(any(OperationContext.class), any(String.class));

    // 2 upserts: one for upstream1 update, one for upstream3 addition
    ArgumentCaptor<String> documentCaptor = ArgumentCaptor.forClass(String.class);
    verify(mockWriteDAO, times(2))
        .upsertDocument(any(OperationContext.class), any(String.class), documentCaptor.capture());

    List<String> documents = documentCaptor.getAllValues();
    // Verify that we have documents for both the update and the addition
    assertTrue(documents.stream().anyMatch(doc -> doc.contains("updatedUser")));
    assertTrue(documents.stream().anyMatch(doc -> doc.contains(upstream3.toString())));
  }

  @Test
  public void testSnapshotEventDropsLineageEvenToSnapshots() throws URISyntaxException {
    Urn snapshotUpstream =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,upstream~1,PROD)");
    Urn liveUpstream = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,live,PROD)");
    VersionSnapshotMarkers.remember(snapshotUpstream, null);
    try {
      UpstreamArray upstreams = new UpstreamArray();
      upstreams.add(createUpstream(liveUpstream));
      upstreams.add(createUpstream(snapshotUpstream));

      // A policy can't list a lineage relationship, so the dataset policy keeps none.
      serviceWithRules(rulesKeeping("dataset", Set.of()))
          .handleChangeEvent(
              TEST_OP_CONTEXT,
              snapshotMcl(SNAPSHOT_URN, Constants.UPSTREAM_LINEAGE_ASPECT_NAME)
                  .setAspect(
                      GenericRecordUtils.serializeAspect(
                          new UpstreamLineage().setUpstreams(upstreams))));

      verify(mockWriteDAO, never())
          .upsertDocument(any(OperationContext.class), any(String.class), any(String.class));
    } finally {
      VersionSnapshotMarkers.forget(snapshotUpstream);
    }
  }

  @Test
  public void testDataProductSnapshotKeepsContainsEdgeOnlyToADatasetSnapshot() {
    VersionSnapshotRules rules = rulesKeeping("dataProduct", Set.of("DataProductContains"));
    VersionSnapshotMarkers.remember(DATASET_SNAPSHOT, null);
    try {
      serviceWithRules(rules)
          .handleChangeEvent(
              TEST_OP_CONTEXT,
              snapshotMcl(DATA_PRODUCT_SNAPSHOT, Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                  .setAspect(
                      GenericRecordUtils.serializeAspect(
                          dataProductWithAssets(LIVE_DATASET, DATASET_SNAPSHOT))));

      ArgumentCaptor<String> documentCaptor = ArgumentCaptor.forClass(String.class);
      verify(mockWriteDAO, times(1))
          .upsertDocument(any(OperationContext.class), any(String.class), documentCaptor.capture());
      assertTrue(documentCaptor.getValue().contains(DATASET_SNAPSHOT.toString()));
      assertFalse(documentCaptor.getValue().contains(LIVE_DATASET.toString()));
    } finally {
      VersionSnapshotMarkers.forget(DATASET_SNAPSHOT);
    }
  }

  @Test
  public void testAssertionSnapshotKeepsAssertsEdgeOnlyToADatasetSnapshot() {
    VersionSnapshotRules rules = rulesKeeping("assertion", Set.of("Asserts"));
    VersionSnapshotMarkers.remember(DATASET_SNAPSHOT, null);
    try {
      UpdateGraphIndicesService service = serviceWithRules(rules);
      service.handleChangeEvent(
          TEST_OP_CONTEXT,
          snapshotMcl(ASSERTION_SNAPSHOT, Constants.ASSERTION_INFO_ASPECT_NAME)
              .setAspect(GenericRecordUtils.serializeAspect(assertionOn(DATASET_SNAPSHOT))));
      ArgumentCaptor<String> documentCaptor = ArgumentCaptor.forClass(String.class);
      verify(mockWriteDAO, times(1))
          .upsertDocument(any(OperationContext.class), any(String.class), documentCaptor.capture());
      assertTrue(documentCaptor.getValue().contains(DATASET_SNAPSHOT.toString()));

      reset(mockWriteDAO);
      service.handleChangeEvent(
          TEST_OP_CONTEXT,
          snapshotMcl(ASSERTION_SNAPSHOT, Constants.ASSERTION_INFO_ASPECT_NAME)
              .setAspect(GenericRecordUtils.serializeAspect(assertionOn(LIVE_DATASET))));
      verify(mockWriteDAO, never())
          .upsertDocument(any(OperationContext.class), any(String.class), any(String.class));
    } finally {
      VersionSnapshotMarkers.forget(DATASET_SNAPSHOT);
    }
  }

  @Test
  public void testSnapshotEventDropsAnUnlistedRelationshipToASnapshot() {
    VersionSnapshotMarkers.remember(DATASET_SNAPSHOT, null);
    try {
      serviceWithRules(rulesKeeping("dataProduct", Set.of("SomethingElse")))
          .handleChangeEvent(
              TEST_OP_CONTEXT,
              snapshotMcl(DATA_PRODUCT_SNAPSHOT, Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                  .setAspect(
                      GenericRecordUtils.serializeAspect(dataProductWithAssets(DATASET_SNAPSHOT))));

      verify(mockWriteDAO, never())
          .upsertDocument(any(OperationContext.class), any(String.class), any(String.class));
    } finally {
      VersionSnapshotMarkers.forget(DATASET_SNAPSHOT);
    }
  }

  @Test
  public void testSnapshotEventWithoutAPolicyKeepsOnlyVersionOf() {
    VersionSnapshotMarkers.remember(DATASET_SNAPSHOT, null);
    try {
      test.handleChangeEvent(
          TEST_OP_CONTEXT,
          snapshotMcl(DATA_PRODUCT_SNAPSHOT, Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
              .setAspect(
                  GenericRecordUtils.serializeAspect(dataProductWithAssets(DATASET_SNAPSHOT))));

      verify(mockWriteDAO, never())
          .upsertDocument(any(OperationContext.class), any(String.class), any(String.class));
    } finally {
      VersionSnapshotMarkers.forget(DATASET_SNAPSHOT);
    }
  }

  @Test
  public void testUnreadableSnapshotPolicyKeepsOnlyVersionOf() {
    VersionSnapshotMarkers.remember(DATASET_SNAPSHOT, null);
    try {
      serviceWithRules(unreadableRules("dataProduct"))
          .handleChangeEvent(
              TEST_OP_CONTEXT,
              snapshotMcl(DATA_PRODUCT_SNAPSHOT, Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                  .setAspect(
                      GenericRecordUtils.serializeAspect(dataProductWithAssets(DATASET_SNAPSHOT))));

      verify(mockWriteDAO, never())
          .upsertDocument(any(OperationContext.class), any(String.class), any(String.class));
    } finally {
      VersionSnapshotMarkers.forget(DATASET_SNAPSHOT);
    }
  }

  @Test
  public void testUnreadableSnapshotPolicyClearsTheSnapshotsEdgesOnAForceIndex() {
    MetadataChangeLog event =
        snapshotMcl(DATA_PRODUCT_SNAPSHOT, Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
            .setAspect(GenericRecordUtils.serializeAspect(dataProductWithAssets(DATASET_SNAPSHOT)));
    event.getSystemMetadata().getProperties().put(FORCE_INDEXING_KEY, "true");

    serviceWithRules(unreadableRules("dataProduct")).handleChangeEvent(TEST_OP_CONTEXT, event);

    verify(mockWriteDAO, times(1)).deleteByQuery(any(OperationContext.class), any());
    verify(mockWriteDAO, never())
        .upsertDocument(any(OperationContext.class), any(String.class), any(String.class));
  }

  @Test
  public void testUnreadableSnapshotPolicyRemovesAnIncludedEdgeOnAnUpdate() {
    VersionSnapshotMarkers.remember(DATASET_SNAPSHOT, null);
    try {
      serviceWithRules(unreadableRules("dataProduct"))
          .handleChangeEvent(
              TEST_OP_CONTEXT,
              snapshotMcl(DATA_PRODUCT_SNAPSHOT, Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                  .setPreviousAspectValue(
                      GenericRecordUtils.serializeAspect(dataProductWithAssets(DATASET_SNAPSHOT)))
                  .setAspect(
                      GenericRecordUtils.serializeAspect(dataProductWithAssets(DATASET_SNAPSHOT))));

      verify(mockWriteDAO, times(1)).deleteDocument(any(OperationContext.class), any(String.class));
      verify(mockWriteDAO, never())
          .upsertDocument(any(OperationContext.class), any(String.class), any(String.class));
    } finally {
      VersionSnapshotMarkers.forget(DATASET_SNAPSHOT);
    }
  }

  private static VersionSnapshotRules unreadableRules(String entityType) {
    VersionSnapshotRules rules = mock(VersionSnapshotRules.class);
    when(rules.rule(entityType)).thenThrow(new IllegalStateException("policy read failed"));
    return rules;
  }

  @Test
  public void testColumnCopyEventReadsNoPolicy() {
    VersionSnapshotRules rules = mock(VersionSnapshotRules.class);
    Urn columnCopy = UrnUtils.getUrn("urn:li:schemaField:(" + SNAPSHOT_URN + ",col_a)");

    serviceWithRules(rules)
        .handleChangeEvent(
            TEST_OP_CONTEXT,
            snapshotMcl(columnCopy, Constants.GLOBAL_TAGS_ASPECT_NAME)
                .setEntityType(Constants.SCHEMA_FIELD_ENTITY_NAME)
                .setAspect(
                    GenericRecordUtils.serializeAspect(
                        new GlobalTags()
                            .setTags(
                                new TagAssociationArray(
                                    new TagAssociation().setTag(new TagUrn("pii")))))));

    verifyNoInteractions(rules);
  }

  @Test
  public void testSnapshotEventUpdateRemovesDroppedAndDisallowedEdges() {
    Urn liveDataset2 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,live2,PROD)");
    VersionSnapshotMarkers.remember(DATASET_SNAPSHOT, null);
    try {
      serviceWithRules(rulesKeeping("dataProduct", Set.of("DataProductContains")))
          .handleChangeEvent(
              TEST_OP_CONTEXT,
              snapshotMcl(DATA_PRODUCT_SNAPSHOT, Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                  .setPreviousAspectValue(
                      GenericRecordUtils.serializeAspect(
                          dataProductWithAssets(LIVE_DATASET, liveDataset2, DATASET_SNAPSHOT)))
                  .setAspect(
                      GenericRecordUtils.serializeAspect(
                          dataProductWithAssets(LIVE_DATASET, DATASET_SNAPSHOT))));

      // liveDataset2 left the aspect; LIVE_DATASET is live, so a snapshot may not keep an edge to
      // it. The edge to the dataset snapshot stays.
      verify(mockWriteDAO, times(2)).deleteDocument(any(OperationContext.class), any(String.class));
      ArgumentCaptor<String> documentCaptor = ArgumentCaptor.forClass(String.class);
      verify(mockWriteDAO, times(1))
          .upsertDocument(any(OperationContext.class), any(String.class), documentCaptor.capture());
      assertTrue(documentCaptor.getValue().contains(DATASET_SNAPSHOT.toString()));
    } finally {
      VersionSnapshotMarkers.forget(DATASET_SNAPSHOT);
    }
  }

  @Test
  public void testForceIndexedSnapshotEventLeavesHeadColumnEdges() {
    MetadataChangeLog event =
        snapshotMcl(SNAPSHOT_URN, Constants.UPSTREAM_LINEAGE_ASPECT_NAME)
            .setAspect(GenericRecordUtils.serializeAspect(columnLineageOntoHeadAndOwnColumns()));
    event.getSystemMetadata().getProperties().put(FORCE_INDEXING_KEY, "true");

    test.handleChangeEvent(TEST_OP_CONTEXT, event);

    assertRemovedSourcesExcludeHeadColumn();
  }

  @Test
  public void testSnapshotAspectDeleteLeavesHeadColumnEdges() {
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.DELETE)
            .setEntityType("dataset")
            .setEntityUrn(SNAPSHOT_URN)
            .setAspectName(Constants.UPSTREAM_LINEAGE_ASPECT_NAME)
            .setPreviousAspectValue(
                GenericRecordUtils.serializeAspect(columnLineageOntoHeadAndOwnColumns()))
            .setPreviousSystemMetadata(
                VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT_URN)));

    assertRemovedSourcesExcludeHeadColumn();
  }

  /**
   * A dataset snapshot's column lineage whose downstreams are its own column copy and HEAD's live
   * column (a column with no copy keeps its live reference).
   */
  private static UpstreamLineage columnLineageOntoHeadAndOwnColumns() {
    Urn upstreamColumn =
        UrnUtils.getUrn(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,upstream,PROD),col_a)");
    FineGrainedLineage columnLineage =
        new FineGrainedLineage()
            .setUpstreamType(FineGrainedLineageUpstreamType.FIELD_SET)
            .setUpstreams(new UrnArray(upstreamColumn))
            .setDownstreamType(FineGrainedLineageDownstreamType.FIELD)
            .setDownstreams(new UrnArray(OWN_COLUMN, HEAD_COLUMN));
    Upstream upstream =
        new Upstream()
            .setDataset(new DatasetUrn(new DataPlatformUrn("hive"), "upstream", FabricType.PROD))
            .setType(DatasetLineageType.TRANSFORMED);
    return new UpstreamLineage()
        .setUpstreams(new UpstreamArray(upstream))
        .setFineGrainedLineages(new FineGrainedLineageArray(columnLineage));
  }

  private void assertRemovedSourcesExcludeHeadColumn() {
    ArgumentCaptor<GraphFilters> removed = ArgumentCaptor.forClass(GraphFilters.class);
    verify(mockWriteDAO, atLeastOnce())
        .deleteByQuery(any(OperationContext.class), removed.capture());
    List<String> sources =
        removed.getAllValues().stream()
            .map(filters -> filters.getSourceEntityFilter().toString())
            .toList();
    assertTrue(sources.stream().anyMatch(source -> source.contains(OWN_COLUMN.toString())));
    assertFalse(sources.stream().anyMatch(source -> source.contains(HEAD_COLUMN.toString())));
  }

  private static AssertionInfo assertionOn(Urn dataset) {
    return new AssertionInfo()
        .setType(AssertionType.CUSTOM)
        .setCustomAssertion(new CustomAssertionInfo().setType("row_count").setEntity(dataset));
  }

  private static DataProductProperties dataProductWithAssets(Urn... assets) {
    DataProductAssociationArray associations = new DataProductAssociationArray();
    for (Urn asset : assets) {
      associations.add(new DataProductAssociation().setDestinationUrn(asset));
    }
    return new DataProductProperties().setAssets(associations);
  }

  @Test
  public void testSnapshotEventKeepsVersionOfEdge() {
    Urn versionSet = UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)");
    VersionProperties versionProperties =
        new VersionProperties()
            .setVersionSet(versionSet)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setSortId("AAAAAAAA")
            .setIsSnapshot(true);

    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        snapshotMcl(SNAPSHOT_URN, Constants.VERSION_PROPERTIES_ASPECT_NAME)
            .setAspect(GenericRecordUtils.serializeAspect(versionProperties)));

    verify(mockWriteDAO, times(1))
        .upsertDocument(any(OperationContext.class), any(String.class), any(String.class));
  }

  @Test
  public void testDeleteMarkedOnlyInPreviousSystemMetadataStillRemovesEdges() {
    test.handleChangeEvent(
        TEST_OP_CONTEXT,
        new MetadataChangeLog()
            .setChangeType(ChangeType.DELETE)
            .setEntityType("dataset")
            .setEntityUrn(SNAPSHOT_URN)
            .setAspectName("datasetKey")
            .setPreviousSystemMetadata(
                VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT_URN)));

    verify(mockWriteDAO, atLeastOnce()).deleteByQuery(any(OperationContext.class), any(), any());
  }

  // Helper method
  private Upstream createUpstream(Urn datasetUrn) throws URISyntaxException {
    return new Upstream()
        .setDataset(DatasetUrn.createFromUrn(datasetUrn))
        .setType(DatasetLineageType.TRANSFORMED)
        .setAuditStamp(
            new AuditStamp()
                .setActor(new CorpuserUrn("testUser"))
                .setTime(System.currentTimeMillis()));
  }

  private static Filter createUrnFilter(@Nonnull final Urn urn) {
    Filter filter = new Filter();
    CriterionArray criterionArray = new CriterionArray();
    Criterion criterion = buildCriterion("urn", Condition.EQUAL, urn.toString());
    criterionArray.add(criterion);
    filter.setOr(
        new ConjunctiveCriterionArray(
            ImmutableList.of(new ConjunctiveCriterion().setAnd(criterionArray))));

    return filter;
  }

  private static final Urn RELATIONSHIP_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:governedBy");

  private static void handleRelationshipPropertyEvent(
      UpdateGraphIndicesService service,
      ChangeType changeType,
      String aspectName,
      RecordTemplate previous,
      RecordTemplate current) {
    MetadataChangeLog event =
        new MetadataChangeLog()
            .setChangeType(changeType)
            .setEntityType(Constants.STRUCTURED_PROPERTY_ENTITY_NAME)
            .setEntityUrn(RELATIONSHIP_PROPERTY_URN)
            .setAspectName(aspectName);
    if (previous != null) {
      event.setPreviousAspectValue(GenericRecordUtils.serializeAspect(previous));
    }
    if (current != null) {
      event.setAspect(GenericRecordUtils.serializeAspect(current));
    }
    service.handleChangeEvent(TEST_OP_CONTEXT, event);
  }

  @Test
  public void testNoReapWhenFlagDisabled() {
    GraphService mockGraph = mock(GraphService.class);
    handleRelationshipPropertyEvent(
        new UpdateGraphIndicesService(
            mockGraph, true, true, false, Collections.emptyList(), entityType -> Optional.empty()),
        ChangeType.UPSERT,
        Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        urnDefinition(),
        urnDefinition().setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string")));

    verify(mockGraph, never()).removeEdgesByLifecycleOwner(any(), any());
  }

  @Test
  public void testReapOnValueTypeChangedAwayFromUrn() {
    GraphService mockGraph = mock(GraphService.class);
    handleRelationshipPropertyEvent(
        UpdateGraphIndicesService.withService(mockGraph),
        ChangeType.UPSERT,
        Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        urnDefinition(),
        urnDefinition().setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string")));

    verify(mockGraph, times(1))
        .removeEdgesByLifecycleOwner(TEST_OP_CONTEXT, RELATIONSHIP_PROPERTY_URN);
  }

  private static StructuredPropertyDefinition urnDefinition() {
    return new StructuredPropertyDefinition()
        .setQualifiedName("governedBy")
        .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")))
        .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.urn"));
  }

  @Test
  public void testPropertyDeleteRemovesItsNode() {
    GraphService mockGraph = mock(GraphService.class);
    handleRelationshipPropertyEvent(
        UpdateGraphIndicesService.withService(mockGraph),
        ChangeType.DELETE,
        Constants.STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
        null,
        null);

    verify(mockGraph, times(1)).removeNode(TEST_OP_CONTEXT, RELATIONSHIP_PROPERTY_URN);
  }

  @Test
  public void testReapOnSettingsDelete() {
    GraphService mockGraph = mock(GraphService.class);
    handleRelationshipPropertyEvent(
        UpdateGraphIndicesService.withService(mockGraph),
        ChangeType.DELETE,
        Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
        new StructuredPropertySettings()
            .setIsRelationship(true)
            .setRelationshipType(UrnUtils.getUrn("urn:li:relationshipType:custom")),
        null);

    verify(mockGraph, times(1))
        .removeEdgesByLifecycleOwner(TEST_OP_CONTEXT, RELATIONSHIP_PROPERTY_URN);
  }

  @Test
  public void testSnapshotDrawsStructuredPropertyEdgesOnlyToSnapshots() {
    Urn relationshipType = UrnUtils.getUrn("urn:li:relationshipType:governedBy");
    AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getEntityRegistry()).thenReturn(TEST_OP_CONTEXT.getEntityRegistry());
    when(retriever.getLatestAspectObjects(any(), any(), any()))
        .thenReturn(
            Map.of(
                RELATIONSHIP_PROPERTY_URN,
                Map.of(
                    Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                    new Aspect(urnDefinition().data()),
                    Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
                    new Aspect(
                        new StructuredPropertySettings()
                            .setIsRelationship(true)
                            .setRelationshipType(relationshipType)
                            .data()))));
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(retriever);
    GraphService mockGraph = mock(GraphService.class);
    StructuredPropertyValueAssignment assignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(RELATIONSHIP_PROPERTY_URN)
            .setValues(
                new PrimitivePropertyValueArray(
                    PrimitivePropertyValue.create(LIVE_DATASET.toString()),
                    PrimitivePropertyValue.create(DATASET_SNAPSHOT.toString())));
    VersionSnapshotMarkers.remember(DATASET_SNAPSHOT, null);
    try {
      new UpdateGraphIndicesService(
              mockGraph,
              true,
              true,
              true,
              List.of(),
              rulesKeeping("dataset", Set.of(relationshipType.toString())))
          .handleChangeEvent(
              opContext,
              snapshotMcl(SNAPSHOT_URN, Constants.STRUCTURED_PROPERTIES_ASPECT_NAME)
                  .setAspect(
                      GenericRecordUtils.serializeAspect(
                          new StructuredProperties()
                              .setProperties(
                                  new StructuredPropertyValueAssignmentArray(assignment)))));

      ArgumentCaptor<Edge> added = ArgumentCaptor.forClass(Edge.class);
      verify(mockGraph, atLeastOnce()).addEdge(eq(opContext), added.capture());
      assertEquals(
          added.getAllValues().stream().map(Edge::getDestination).toList(),
          List.of(DATASET_SNAPSHOT));
    } finally {
      VersionSnapshotMarkers.forget(DATASET_SNAPSHOT);
    }
  }

  /** An upsert change log on {@code snapshotUrn}, carrying its own snapshot marker. */
  private static MetadataChangeLog snapshotMcl(Urn snapshotUrn, String aspectName) {
    return new MetadataChangeLog()
        .setChangeType(ChangeType.UPSERT)
        .setEntityType(snapshotUrn.getEntityType())
        .setEntityUrn(snapshotUrn)
        .setAspectName(aspectName)
        .setSystemMetadata(VersionSnapshotMarker.mark(new SystemMetadata(), snapshotUrn));
  }
}
