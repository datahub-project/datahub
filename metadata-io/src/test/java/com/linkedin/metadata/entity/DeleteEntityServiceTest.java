package com.linkedin.metadata.entity;

import static com.linkedin.metadata.search.utils.QueryUtils.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.FormAssociation;
import com.linkedin.common.FormAssociationArray;
import com.linkedin.common.FormVerificationAssociationArray;
import com.linkedin.common.Forms;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.container.Container;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.file.BucketStorageLocation;
import com.linkedin.file.DataHubFileInfo;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.aspect.models.graph.RelatedEntity;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.run.DeleteReferencesResponse;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.CascadeOperationContext;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.metadata.utils.objectstorage.ObjectStorageClient;
import com.linkedin.metadata.utils.objectstorage.ObjectStorageReference;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.net.URISyntaxException;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class DeleteEntityServiceTest {

  protected OperationContext opContext;
  protected EbeanAspectDao _aspectDao;
  protected EntityServiceImpl _entityServiceImpl;
  protected GraphService _graphService = Mockito.mock(GraphService.class);
  protected DeleteEntityService _deleteEntityService;
  protected UpdateIndicesService _mockUpdateIndicesService;
  protected EntitySearchService _mockSearchService;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  private static RelatedEntitiesScrollResult emptyScrollGraphResult() {
    return RelatedEntitiesScrollResult.builder()
        .numResults(0)
        .pageSize(0)
        .scrollId(null)
        .entities(ImmutableList.of())
        .build();
  }

  private static RelatedEntitiesScrollResult scrollGraphResult(
      int numResults, String scrollId, List<RelatedEntities> entities) {
    return RelatedEntitiesScrollResult.builder()
        .numResults(numResults)
        .pageSize(entities.size())
        .scrollId(scrollId)
        .entities(entities)
        .build();
  }

  /** Creates a RelatedEntities for INCOMING direction (entity references the deleted URN). */
  private static RelatedEntities incomingRelation(
      String relationshipType, String entityUrn, String deletedUrn) {
    return new RelatedEntities(
        relationshipType, entityUrn, deletedUrn, RelationshipDirection.INCOMING, null);
  }

  public DeleteEntityServiceTest() {
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    _aspectDao = mock(EbeanAspectDao.class);
    _mockUpdateIndicesService = mock(UpdateIndicesService.class);
    _mockSearchService = mock(EntitySearchService.class);
    PreProcessHooks preProcessHooks = new PreProcessHooks();
    preProcessHooks.setUiEnabled(true);
    _entityServiceImpl =
        new EntityServiceImpl(
            _aspectDao,
            mock(EventProducer.class),
            preProcessHooks,
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(true).setEnableBrowseV2(true),
            mock(MetricUtils.class));
    _entityServiceImpl.setUpdateIndicesService(_mockUpdateIndicesService);
    _deleteEntityService =
        DeleteEntityService.builder()
            .entityService(_entityServiceImpl)
            .graphService(_graphService)
            .searchService(_mockSearchService)
            .build();

    setupDefaultFileScrollMock(_mockSearchService);
  }

  /**
   * Setup default mock for file searches to return empty results. This is needed because
   * deleteFileReferences is called for every entity deletion.
   */
  private void setupDefaultFileScrollMock(EntitySearchService searchService) {
    ScrollResult emptyFileScrollResult = new ScrollResult();
    emptyFileScrollResult.setEntities(new SearchEntityArray());
    emptyFileScrollResult.setNumEntities(0);

    // Mock file entity searches to return empty results
    // Use lenient() so other, more specific mocks can override this
    Mockito.lenient()
        .when(
            searchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set != null && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.isNull(),
                Mockito.any(),
                Mockito.eq("5m"),
                Mockito.anyInt()))
        .thenReturn(emptyFileScrollResult);
  }

  /**
   * This test checks whether deleting non array references in PDL aspects generates a valid MCP.
   */
  @Test
  public void testDeleteUniqueRefGeneratesValidMCP() {
    // Explicitly set up file mock to return empty results (no files to delete)
    ScrollResult emptyFileScrollResult = new ScrollResult();
    emptyFileScrollResult.setEntities(new SearchEntityArray());
    emptyFileScrollResult.setNumEntities(0);
    Mockito.when(
            _mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set != null && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.any(),
                Mockito.any(),
                Mockito.eq("5m"),
                Mockito.anyInt()))
        .thenReturn(emptyFileScrollResult);

    final Urn dataset = UrnUtils.toDatasetUrn("snowflake", "test", "DEV");
    final Urn container = UrnUtils.getUrn("urn:li:container:d1006cf3-3ff9-48e3-85cd-26eb23775ab2");

    final RelatedEntitiesScrollResult mockScrollResult =
        scrollGraphResult(
            1,
            null,
            ImmutableList.of(
                incomingRelation("IsPartOf", dataset.toString(), container.toString())));

    Mockito.when(
            _graphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", container.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(mockScrollResult);

    final EntityResponse entityResponse = new EntityResponse();
    entityResponse.setUrn(dataset);
    entityResponse.setEntityName(dataset.getEntityType());
    final Container containerAspect = new Container();
    containerAspect.setContainer(container);
    final EntityAspectIdentifier dbKey =
        new EntityAspectIdentifier(dataset.toString(), Constants.CONTAINER_ASPECT_NAME, 0);

    final EntityAspect dbValue = new EntityAspect();
    dbValue.setUrn(dataset.toString());
    dbValue.setVersion(0);
    dbValue.setAspect(Constants.CONTAINER_ASPECT_NAME);
    dbValue.setMetadata(RecordUtils.toJsonString(containerAspect));
    dbValue.setSystemMetadata(
        RecordUtils.toJsonString(SystemMetadataUtils.createDefaultSystemMetadata()));
    final AuditStamp auditStamp = AuditStampUtils.createDefaultAuditStamp();
    dbValue.setCreatedBy(auditStamp.getActor().toString());
    dbValue.setCreatedOn(new Timestamp(auditStamp.getTime()));

    final Map<EntityAspectIdentifier, EntityAspect> dbEntries = Map.of(dbKey, dbValue);
    Mockito.when(_aspectDao.batchGet(Mockito.any(), Mockito.any(), Mockito.anyBoolean()))
        .thenReturn(dbEntries);

    RollbackResult result =
        new RollbackResult(
            dataset,
            Constants.DATASET_ENTITY_NAME,
            Constants.CONTAINER_ASPECT_NAME,
            containerAspect,
            null,
            null,
            null,
            ChangeType.DELETE,
            false,
            1);

    Mockito.when(
            _aspectDao.runInTransactionWithRetry(Mockito.any(), Mockito.any(), Mockito.anyInt()))
        .thenReturn(Optional.of(result));

    final DeleteReferencesResponse response =
        _deleteEntityService.deleteReferencesTo(opContext, container, false);
    assertEquals(1, (int) response.getTotal());
    assertFalse(response.getRelatedAspects().isEmpty());
  }

  /** Snapshots are immutable and keep dangling references: cleanup must not rewrite them. */
  @Test
  public void testGraphReferenceCleanupSkipsSnapshotReferrers() throws Exception {
    final EntityService<?> entityService = Mockito.mock(EntityService.class);
    final DeleteEntityService service =
        DeleteEntityService.builder()
            .entityService(entityService)
            .graphService(_graphService)
            .searchService(_mockSearchService)
            .build();
    final Urn container = UrnUtils.getUrn("urn:li:container:d1006cf3-3ff9-48e3-85cd-26eb23775ab2");
    final Urn snapshot = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,t~1,DEV)");
    // Named like a snapshot, but not marked as one.
    final Urn lookalike = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,t~2,DEV)");
    final AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);
    Mockito.when(aspectRetriever.getEntityRegistry()).thenReturn(opContext.getEntityRegistry());
    final OperationContext withStoredKeys = Mockito.spy(opContext);
    Mockito.doReturn(withStoredKeys).when(withStoredKeys).withReadPreference(any());
    Mockito.doReturn(aspectRetriever).when(withStoredKeys).getAspectRetriever();
    for (Urn referrer : List.of(snapshot, lookalike)) {
      final SystemMetadata keyMetadata = new SystemMetadata();
      if (referrer.equals(snapshot)) {
        VersionSnapshotMarker.mark(keyMetadata, snapshot);
      }
      final SystemAspect key = Mockito.mock(SystemAspect.class);
      Mockito.when(key.getSystemMetadata()).thenReturn(keyMetadata);
      Mockito.when(
              aspectRetriever.getLatestSystemAspect(
                  any(), eq(referrer), eq(Constants.DATASET_KEY_ASPECT_NAME)))
          .thenReturn(key);
      Mockito.when(
              entityService.getEntityV2(
                  any(OperationContext.class),
                  eq(Constants.DATASET_ENTITY_NAME),
                  eq(referrer),
                  any()))
          .thenReturn(
              new EntityResponse()
                  .setUrn(referrer)
                  .setAspects(
                      new EnvelopedAspectMap(
                          Map.of(
                              Constants.CONTAINER_ASPECT_NAME,
                              new EnvelopedAspect()
                                  .setName(Constants.CONTAINER_ASPECT_NAME)
                                  .setValue(
                                      new com.linkedin.entity.Aspect(
                                          new Container().setContainer(container).data()))))));
    }
    Mockito.when(
            _graphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", container.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(
            scrollGraphResult(
                2,
                null,
                ImmutableList.of(
                    incomingRelation("IsPartOf", snapshot.toString(), container.toString()),
                    incomingRelation("IsPartOf", lookalike.toString(), container.toString()))));

    service.deleteReferencesTo(withStoredKeys, container, false);

    Mockito.verify(entityService)
        .deleteAspect(
            any(),
            eq(lookalike.toString()),
            eq(Constants.CONTAINER_ASPECT_NAME),
            any(),
            anyBoolean());
    Mockito.verify(entityService, Mockito.never())
        .deleteAspect(any(), eq(snapshot.toString()), anyString(), any(), anyBoolean());
  }

  /** This test checks whether updating search references works properly (for forms only for now) */
  @Test
  public void testDeleteSearchReferences() {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    EntitySearchService mockSearchService = Mockito.mock(EntitySearchService.class);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(_graphService)
            .searchService(mockSearchService)
            .build();

    final Urn dataset = UrnUtils.toDatasetUrn("snowflake", "test", "DEV");
    final Urn form = UrnUtils.getUrn("urn:li:form:12345");

    // Mock file entity searches to return empty results (no files to delete)
    ScrollResult emptyFileScrollResult = new ScrollResult();
    emptyFileScrollResult.setEntities(new SearchEntityArray());
    emptyFileScrollResult.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set != null && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.any(),
                Mockito.any(),
                Mockito.eq("5m"),
                Mockito.anyInt()))
        .thenReturn(emptyFileScrollResult);

    ScrollResult scrollResult = new ScrollResult();
    SearchEntityArray entities = new SearchEntityArray();
    SearchEntity searchEntity = new SearchEntity();
    searchEntity.setEntity(dataset);
    entities.add(searchEntity);
    scrollResult.setEntities(entities);
    scrollResult.setNumEntities(1);
    scrollResult.setScrollId("1");
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set == null || !set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(null),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(scrollResult);

    ScrollResult scrollResult2 = new ScrollResult();
    scrollResult2.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set == null || !set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq("1"),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(scrollResult2);

    Forms formsAspect = new Forms();
    FormAssociationArray incompleteForms = new FormAssociationArray();
    FormAssociation formAssociation = new FormAssociation();
    formAssociation.setUrn(form);
    incompleteForms.add(formAssociation);
    formsAspect.setIncompleteForms(incompleteForms);
    formsAspect.setCompletedForms(new FormAssociationArray());
    formsAspect.setVerifications(new FormVerificationAssociationArray());
    Mockito.when(
            mockEntityService.getLatestAspect(
                Mockito.any(OperationContext.class), Mockito.eq(dataset), Mockito.eq("forms")))
        .thenReturn(formsAspect);

    // no entities with relationships on forms
    Mockito.when(
            _graphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", form.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(emptyScrollGraphResult());

    final DeleteReferencesResponse response =
        deleteEntityService.deleteReferencesTo(opContext, form, false);

    // ensure we ingest one MCP for cleaning up forms reference
    Mockito.verify(mockEntityService, Mockito.times(1))
        .ingestProposal(
            any(),
            Mockito.any(MetadataChangeProposal.class),
            Mockito.any(AuditStamp.class),
            Mockito.eq(true));
    assertEquals(1, (int) response.getTotal());
    assertTrue(response.getRelatedAspects().isEmpty());
  }

  /** This test ensures we aren't issuing MCPs if there are no search references */
  @Test
  public void testDeleteNoSearchReferences() {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    EntitySearchService mockSearchService = Mockito.mock(EntitySearchService.class);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(_graphService)
            .searchService(mockSearchService)
            .build();

    final Urn dataset = UrnUtils.toDatasetUrn("snowflake", "test", "DEV");
    final Urn form = UrnUtils.getUrn("urn:li:form:12345");

    // Mock file entity searches to return empty results (no files to delete)
    ScrollResult emptyFileScrollResult = new ScrollResult();
    emptyFileScrollResult.setEntities(new SearchEntityArray());
    emptyFileScrollResult.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set != null && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.any(),
                Mockito.any(),
                Mockito.eq("5m"),
                Mockito.anyInt()))
        .thenReturn(emptyFileScrollResult);

    ScrollResult scrollResult = new ScrollResult();
    scrollResult.setEntities(new SearchEntityArray());
    scrollResult.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set == null || !set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(null),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(scrollResult);

    // no entities with relationships on forms
    Mockito.when(
            _graphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", form.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(emptyScrollGraphResult());

    final DeleteReferencesResponse response =
        deleteEntityService.deleteReferencesTo(opContext, form, false);

    // ensure we did not ingest anything if there are no references
    Mockito.verify(mockEntityService, Mockito.times(0))
        .ingestProposal(
            any(),
            Mockito.any(MetadataChangeProposal.class),
            Mockito.any(AuditStamp.class),
            Mockito.eq(true));
    assertEquals(0, (int) response.getTotal());
    assertTrue(response.getRelatedAspects().isEmpty());
  }

  /** This test checks to make sure we don't issue MCPs if this is a dry-run */
  @Test
  public void testDeleteSearchReferencesDryRun() {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    EntitySearchService mockSearchService = Mockito.mock(EntitySearchService.class);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(_graphService)
            .searchService(mockSearchService)
            .build();

    final Urn dataset = UrnUtils.toDatasetUrn("snowflake", "test", "DEV");
    final Urn form = UrnUtils.getUrn("urn:li:form:12345");

    // Mock file entity searches to return empty results (no files to delete)
    ScrollResult emptyFileScrollResult = new ScrollResult();
    emptyFileScrollResult.setEntities(new SearchEntityArray());
    emptyFileScrollResult.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set != null && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.any(),
                Mockito.any(),
                Mockito.eq("5m"),
                Mockito.anyInt()))
        .thenReturn(emptyFileScrollResult);

    ScrollResult scrollResult = new ScrollResult();
    SearchEntityArray entities = new SearchEntityArray();
    SearchEntity searchEntity = new SearchEntity();
    searchEntity.setEntity(dataset);
    entities.add(searchEntity);
    scrollResult.setEntities(entities);
    scrollResult.setNumEntities(1);
    scrollResult.setScrollId("1");
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set == null || !set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(null),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(scrollResult);

    ScrollResult scrollResult2 = new ScrollResult();
    scrollResult2.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set == null || !set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq("1"),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(scrollResult2);

    // no entities with relationships on forms
    Mockito.when(
            _graphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", form.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(emptyScrollGraphResult());

    final DeleteReferencesResponse response =
        deleteEntityService.deleteReferencesTo(opContext, form, false);

    // ensure we do not ingest anything since this is dry-run, but the total returns 1
    Mockito.verify(mockEntityService, Mockito.times(0))
        .ingestProposal(
            any(),
            Mockito.any(MetadataChangeProposal.class),
            Mockito.any(AuditStamp.class),
            Mockito.eq(true));
    assertEquals(1, (int) response.getTotal());
    assertTrue(response.getRelatedAspects().isEmpty());
  }

  /**
   * Tests that dry-run with graph references returns the correct total and does not process any
   * deletions. The scroll-based pagination should not continue past the first page in dry-run mode.
   */
  @Test
  public void testDryRunWithGraphReferencesReturnsCountWithoutProcessing()
      throws URISyntaxException {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    EntitySearchService mockSearchService = Mockito.mock(EntitySearchService.class);
    GraphService mockGraphService = Mockito.mock(GraphService.class);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(mockGraphService)
            .searchService(mockSearchService)
            .build();

    final Urn container = UrnUtils.getUrn("urn:li:container:dry-run-test");
    final String containerStr = container.toString();

    // Graph has 3 referencing entities across 2 pages — but dry-run should not paginate
    ImmutableList<RelatedEntities> entities =
        ImmutableList.of(
            incomingRelation(
                "IsPartOf", "urn:li:dataset:(urn:li:dataPlatform:s,t1,PROD)", containerStr),
            incomingRelation(
                "IsPartOf", "urn:li:dataset:(urn:li:dataPlatform:s,t2,PROD)", containerStr));

    RelatedEntitiesScrollResult firstPage = scrollGraphResult(3, "scroll-1", entities);

    Mockito.when(
            mockGraphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", containerStr)),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(firstPage);

    // Mock empty search results (files, forms, etc.)
    ScrollResult emptyScrollResult = new ScrollResult();
    emptyScrollResult.setEntities(new SearchEntityArray());
    emptyScrollResult.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.any(),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.any(),
                Mockito.any(),
                Mockito.any(),
                Mockito.anyInt()))
        .thenReturn(emptyScrollResult);

    // Mock entity lookups for the preview (getRelatedAspectStream)
    Mockito.when(
            mockEntityService.getEntityV2(
                any(OperationContext.class),
                Mockito.anyString(),
                Mockito.any(Urn.class),
                Mockito.anySet()))
        .thenReturn(null);

    final DeleteReferencesResponse response =
        deleteEntityService.deleteReferencesTo(opContext, container, true);

    // Total should reflect graph count (3) even though only 2 were in the first page
    assertEquals(3, (int) response.getTotal());

    // Dry-run: scrollRelatedEntities should be called exactly once (no pagination)
    Mockito.verify(mockGraphService, Mockito.times(1))
        .scrollRelatedEntities(
            any(OperationContext.class),
            nullable(Set.class),
            eq(newFilter("urn", containerStr)),
            nullable(Set.class),
            eq(EMPTY_FILTER),
            eq(ImmutableSet.of()),
            eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
            eq(Edge.EDGE_SORT_CRITERION),
            nullable(String.class),
            eq("5m"),
            eq(1000),
            nullable(Long.class),
            nullable(Long.class));

    // No deletions should have been attempted
    Mockito.verify(mockEntityService, Mockito.never())
        .ingestProposal(
            any(),
            Mockito.any(MetadataChangeProposal.class),
            Mockito.any(AuditStamp.class),
            Mockito.anyBoolean());
  }

  /**
   * Graph cleanup applies one page before asking for the next, and drops the page it has already
   * applied. The second scroll clears the first page's list; a retained copy would still be read.
   */
  @Test
  public void testDeleteGraphReferencesAppliesOnePageBeforeReadingTheNext()
      throws URISyntaxException {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    GraphService mockGraphService = Mockito.mock(GraphService.class);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(mockGraphService)
            .searchService(mock(EntitySearchService.class))
            .build();

    final Urn deleted = UrnUtils.getUrn("urn:li:tag:paged");
    final Urn firstReferrer = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:s,first,PROD)");
    final Urn secondReferrer =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:s,second,PROD)");
    final List<RelatedEntities> firstPageEntities = new java.util.ArrayList<>();
    firstPageEntities.add(
        incomingRelation("TaggedWith", firstReferrer.toString(), deleted.toString()));
    final RelatedEntitiesScrollResult firstPage =
        scrollGraphResult(2, "scroll-1", firstPageEntities);
    final RelatedEntitiesScrollResult secondPage =
        scrollGraphResult(
            2,
            null,
            List.of(incomingRelation("TaggedWith", secondReferrer.toString(), deleted.toString())));

    Mockito.when(
            mockGraphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", deleted.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenAnswer(
            invocation -> {
              if (invocation.getArgument(8) == null) {
                return firstPage;
              }
              firstPageEntities.clear();
              return secondPage;
            });
    Mockito.when(
            mockEntityService.getEntityV2(
                any(OperationContext.class),
                Mockito.anyString(),
                Mockito.any(Urn.class),
                Mockito.anySet()))
        .thenReturn(null);

    deleteEntityService.deleteGraphReferences(opContext, deleted);

    final InOrder inOrder = Mockito.inOrder(mockGraphService, mockEntityService);
    inOrder
        .verify(mockGraphService)
        .scrollRelatedEntities(
            any(OperationContext.class),
            nullable(Set.class),
            eq(newFilter("urn", deleted.toString())),
            nullable(Set.class),
            eq(EMPTY_FILTER),
            eq(ImmutableSet.of()),
            eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
            eq(Edge.EDGE_SORT_CRITERION),
            Mockito.isNull(),
            eq("5m"),
            eq(1000),
            nullable(Long.class),
            nullable(Long.class));
    inOrder
        .verify(mockEntityService)
        .getEntityV2(
            any(OperationContext.class), eq("dataset"), eq(firstReferrer), Mockito.anySet());
    inOrder
        .verify(mockGraphService)
        .scrollRelatedEntities(
            any(OperationContext.class),
            nullable(Set.class),
            eq(newFilter("urn", deleted.toString())),
            nullable(Set.class),
            eq(EMPTY_FILTER),
            eq(ImmutableSet.of()),
            eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
            eq(Edge.EDGE_SORT_CRITERION),
            eq("scroll-1"),
            eq("5m"),
            eq(1000),
            nullable(Long.class),
            nullable(Long.class));
    inOrder
        .verify(mockEntityService)
        .getEntityV2(
            any(OperationContext.class), eq("dataset"), eq(secondReferrer), Mockito.anySet());
    assertTrue(firstPageEntities.isEmpty());
  }

  @DataProvider(name = "dryRun")
  public static Object[][] dryRun() {
    return new Object[][] {{true}, {false}};
  }

  private static final Urn TAG_WITH_AN_UNKNOWN_REFERRER = UrnUtils.getUrn("urn:li:tag:pii");
  private static final Urn UNKNOWN_TYPE_REFERRER =
      UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc");
  private static final Urn KNOWN_REFERRER =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:s,t1,PROD)");

  /**
   * A service whose graph holds two references to {@link #TAG_WITH_AN_UNKNOWN_REFERRER}: one from
   * an entity type only a newer build knows, one from a dataset.
   */
  private static DeleteEntityService serviceWithAnUnknownTypeReferrer(
      EntityService<?> entityService, @Nullable MetricUtils metricUtils) {
    EntitySearchService mockSearchService = Mockito.mock(EntitySearchService.class);
    GraphService mockGraphService = Mockito.mock(GraphService.class);
    final String tag = TAG_WITH_AN_UNKNOWN_REFERRER.toString();
    RelatedEntitiesScrollResult page =
        scrollGraphResult(
            2,
            null,
            ImmutableList.of(
                incomingRelation("TaggedWith", UNKNOWN_TYPE_REFERRER.toString(), tag),
                incomingRelation("TaggedWith", KNOWN_REFERRER.toString(), tag)));
    Mockito.when(
            mockGraphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", tag)),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(page);
    ScrollResult emptyScrollResult = new ScrollResult();
    emptyScrollResult.setEntities(new SearchEntityArray());
    emptyScrollResult.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.any(),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.any(),
                Mockito.any(),
                Mockito.any(),
                Mockito.anyInt()))
        .thenReturn(emptyScrollResult);
    return DeleteEntityService.builder()
        .entityService(entityService)
        .graphService(mockGraphService)
        .searchService(mockSearchService)
        .metricUtils(metricUtils)
        .build();
  }

  @Test(dataProvider = "dryRun")
  public void testReferrerOfUnknownEntityTypeIsSkipped(boolean dryRun) throws URISyntaxException {
    // After a version rollback the graph can hold a reference from an entity type only a newer
    // build knows. The reference cleanup and its dry-run preview skip it instead of failing.
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    DeleteEntityService deleteEntityService =
        serviceWithAnUnknownTypeReferrer(mockEntityService, null);

    final DeleteReferencesResponse response =
        deleteEntityService.deleteReferencesTo(opContext, TAG_WITH_AN_UNKNOWN_REFERRER, dryRun);

    assertEquals(2, (int) response.getTotal());
    // The unknown-type referrer is never looked up; the known one still is.
    Mockito.verify(mockEntityService, Mockito.never())
        .getEntityV2(
            any(OperationContext.class),
            Mockito.anyString(),
            eq(UNKNOWN_TYPE_REFERRER),
            Mockito.anySet());
    Mockito.verify(mockEntityService, Mockito.atLeastOnce())
        .getEntityV2(
            any(OperationContext.class), Mockito.anyString(), eq(KNOWN_REFERRER), Mockito.anySet());
  }

  @Test
  public void testReferrerOfUnknownEntityTypeLeftIsCounted() {
    // Its reference stays, so it is counted as the cascade's unknown_reference_left outcome, and
    // not again as an error.
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    DeleteEntityService deleteEntityService =
        serviceWithAnUnknownTypeReferrer(
            Mockito.mock(EntityService.class),
            MetricUtils.builder().registry(meterRegistry).build());

    deleteEntityService.deleteReferencesTo(opContext, TAG_WITH_AN_UNKNOWN_REFERRER, false);

    Counter left =
        meterRegistry
            .find("datahub.cascade.outcomes")
            .tag("outcome", DeleteEntityService.UNKNOWN_REFERENCE_LEFT_OUTCOME)
            .counter();
    assertNotNull(left);
    assertEquals(left.count(), 1.0);
    assertOnlyTheKnownReferrerCountsAnError(meterRegistry);
  }

  @Test
  public void testReferrerOfUnknownEntityTypeLeftByGraphReferenceCleanupIsCounted() {
    // The graph-only cleanup a hard delete runs counts it the same way.
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    DeleteEntityService deleteEntityService =
        serviceWithAnUnknownTypeReferrer(
            Mockito.mock(EntityService.class),
            MetricUtils.builder().registry(meterRegistry).build());

    deleteEntityService.deleteGraphReferences(opContext, TAG_WITH_AN_UNKNOWN_REFERRER);

    Counter left =
        meterRegistry
            .find("datahub.cascade.outcomes")
            .tag("outcome", DeleteEntityService.UNKNOWN_REFERENCE_LEFT_OUTCOME)
            .counter();
    assertNotNull(left);
    assertEquals(left.count(), 1.0);
    assertOnlyTheKnownReferrerCountsAnError(meterRegistry);
  }

  private static void assertOnlyTheKnownReferrerCountsAnError(SimpleMeterRegistry meterRegistry) {
    // The one error is the known referrer's, which has no stored aspect in this mock. The cascade
    // tags its errors with the last error type only, so the count is what shows a second error.
    assertEquals(
        meterRegistry.find("datahub.cascade.errors").counters().stream()
            .mapToDouble(Counter::count)
            .sum(),
        1.0);
  }

  @Test
  public void testReferrerOfUnknownEntityTypeStrictHandlingFailsAndCountsNothing() {
    // With unknown data not tolerated, the cleanup fails on it as before and nothing is counted.
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    DeleteEntityService deleteEntityService =
        serviceWithAnUnknownTypeReferrer(
            Mockito.mock(EntityService.class),
            MetricUtils.builder().registry(meterRegistry).build());

    // The registry's own "entity not found" failure, not some other exception from the mocks.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            deleteEntityService.deleteReferencesTo(opContext, TAG_WITH_AN_UNKNOWN_REFERRER, false));
    assertNull(
        meterRegistry
            .find("datahub.cascade.outcomes")
            .tag("outcome", DeleteEntityService.UNKNOWN_REFERENCE_LEFT_OUTCOME)
            .counter());
  }

  /** Test that file cleanup is triggered when deleting an entity with files */
  @Test
  public void testDeleteFileReferences() {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    ObjectStorageClient mockObjectStorageClient = Mockito.mock(ObjectStorageClient.class);
    Mockito.when(mockObjectStorageClient.isConfigured()).thenReturn(true);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(_graphService)
            .searchService(_mockSearchService)
            .objectStorageClient(mockObjectStorageClient)
            .build();

    final Urn dataset = UrnUtils.toDatasetUrn("snowflake", "test", "DEV");
    final Urn fileUrn = UrnUtils.getUrn("urn:li:dataHubFile:test-file-id");

    // Mock file search result
    ScrollResult fileScrollResult = new ScrollResult();
    SearchEntityArray fileEntities = new SearchEntityArray();
    SearchEntity fileEntity = new SearchEntity();
    fileEntity.setEntity(fileUrn);
    fileEntities.add(fileEntity);
    fileScrollResult.setEntities(fileEntities);
    fileScrollResult.setNumEntities(1);
    fileScrollResult.setScrollId("1");

    Mockito.when(
            _mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set ->
                        set != null
                            && set.size() == 1
                            && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(null),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(fileScrollResult);

    ScrollResult emptyScrollResult = new ScrollResult();
    emptyScrollResult.setNumEntities(0);
    Mockito.when(
            _mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set ->
                        set != null
                            && set.size() == 1
                            && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq("1"),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(emptyScrollResult);

    // Mock file info aspect
    DataHubFileInfo fileInfo = new DataHubFileInfo();
    fileInfo.setReferencedByAsset(dataset);
    BucketStorageLocation location = new BucketStorageLocation();
    location.setStorageBucket("test-bucket");
    location.setStorageKey("test-key");
    fileInfo.setBucketStorageLocation(location);

    Mockito.when(
            mockEntityService.getLatestAspect(
                Mockito.any(OperationContext.class),
                eq(fileUrn),
                eq(Constants.DATAHUB_FILE_INFO_ASPECT_NAME)))
        .thenReturn(fileInfo);

    // No other relationships
    Mockito.when(
            _graphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", dataset.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(emptyScrollGraphResult());

    final DeleteReferencesResponse response =
        deleteEntityService.deleteReferencesTo(opContext, dataset, false);

    // Verify S3 delete was called
    Mockito.verify(mockObjectStorageClient, Mockito.times(1))
        .deleteObject(new ObjectStorageReference("test-bucket", "test-key"));

    // Verify file entity was soft-deleted
    Mockito.verify(mockEntityService, Mockito.times(1))
        .ingestProposal(
            any(OperationContext.class),
            Mockito.any(MetadataChangeProposal.class),
            Mockito.any(AuditStamp.class),
            eq(true));
  }

  /** Test that file cleanup is skipped when ObjectStorageClient is not configured */
  @Test
  public void testDeleteFileReferencesWithoutObjectStorageClient() {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(_graphService)
            .searchService(_mockSearchService)
            .build();

    final Urn dataset = UrnUtils.toDatasetUrn("snowflake", "test", "DEV");
    final Urn fileUrn = UrnUtils.getUrn("urn:li:dataHubFile:test-file-id");

    // Mock file search result
    ScrollResult fileScrollResult = new ScrollResult();
    SearchEntityArray fileEntities = new SearchEntityArray();
    SearchEntity fileEntity = new SearchEntity();
    fileEntity.setEntity(fileUrn);
    fileEntities.add(fileEntity);
    fileScrollResult.setEntities(fileEntities);
    fileScrollResult.setNumEntities(1);
    fileScrollResult.setScrollId("1");

    Mockito.when(
            _mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set ->
                        set != null
                            && set.size() == 1
                            && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(null),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(fileScrollResult);

    ScrollResult emptyScrollResult = new ScrollResult();
    emptyScrollResult.setNumEntities(0);
    Mockito.when(
            _mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set ->
                        set != null
                            && set.size() == 1
                            && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq("1"),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(emptyScrollResult);

    // Mock file info aspect
    DataHubFileInfo fileInfo = new DataHubFileInfo();
    fileInfo.setReferencedByAsset(dataset);
    BucketStorageLocation location = new BucketStorageLocation();
    location.setStorageBucket("test-bucket");
    location.setStorageKey("test-key");
    fileInfo.setBucketStorageLocation(location);

    Mockito.when(
            mockEntityService.getLatestAspect(
                Mockito.any(OperationContext.class),
                eq(fileUrn),
                eq(Constants.DATAHUB_FILE_INFO_ASPECT_NAME)))
        .thenReturn(fileInfo);

    // No other relationships
    Mockito.when(
            _graphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", dataset.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(emptyScrollGraphResult());

    final DeleteReferencesResponse response =
        deleteEntityService.deleteReferencesTo(opContext, dataset, false);

    // Verify file entity was still soft-deleted even without ObjectStorageClient
    Mockito.verify(mockEntityService, Mockito.times(1))
        .ingestProposal(
            any(OperationContext.class),
            Mockito.any(MetadataChangeProposal.class),
            Mockito.any(AuditStamp.class),
            eq(true));
  }

  /**
   * Test that file cleanup continues even if object storage deletion fails. We soft-delete the
   * entity to avoid leaving the parent entity in limbo. The tradeoff is accepting a potential
   * orphaned storage object.
   */
  @Test
  public void testDeleteFileReferencesWithObjectStorageFailure() {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    ObjectStorageClient mockObjectStorageClient = Mockito.mock(ObjectStorageClient.class);
    Mockito.when(mockObjectStorageClient.isConfigured()).thenReturn(true);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(_graphService)
            .searchService(_mockSearchService)
            .objectStorageClient(mockObjectStorageClient)
            .build();

    final Urn dataset = UrnUtils.toDatasetUrn("snowflake", "test", "DEV");
    final Urn fileUrn = UrnUtils.getUrn("urn:li:dataHubFile:test-file-id");

    // Mock file search result
    ScrollResult fileScrollResult = new ScrollResult();
    SearchEntityArray fileEntities = new SearchEntityArray();
    SearchEntity fileEntity = new SearchEntity();
    fileEntity.setEntity(fileUrn);
    fileEntities.add(fileEntity);
    fileScrollResult.setEntities(fileEntities);
    fileScrollResult.setNumEntities(1);
    fileScrollResult.setScrollId("1");

    Mockito.when(
            _mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set ->
                        set != null
                            && set.size() == 1
                            && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(null),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(fileScrollResult);

    ScrollResult emptyScrollResult = new ScrollResult();
    emptyScrollResult.setNumEntities(0);
    Mockito.when(
            _mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set ->
                        set != null
                            && set.size() == 1
                            && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq("1"),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(emptyScrollResult);

    // Mock file info aspect
    DataHubFileInfo fileInfo = new DataHubFileInfo();
    fileInfo.setReferencedByAsset(dataset);
    BucketStorageLocation location = new BucketStorageLocation();
    location.setStorageBucket("test-bucket");
    location.setStorageKey("test-key");
    fileInfo.setBucketStorageLocation(location);

    Mockito.when(
            mockEntityService.getLatestAspect(
                Mockito.any(OperationContext.class),
                eq(fileUrn),
                eq(Constants.DATAHUB_FILE_INFO_ASPECT_NAME)))
        .thenReturn(fileInfo);

    // Make object storage deletion throw an exception
    Mockito.doThrow(new RuntimeException("object storage error"))
        .when(mockObjectStorageClient)
        .deleteObject(new ObjectStorageReference("test-bucket", "test-key"));

    // No other relationships
    Mockito.when(
            _graphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", dataset.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(emptyScrollGraphResult());

    // Operation should succeed despite S3 failure
    final DeleteReferencesResponse response =
        deleteEntityService.deleteReferencesTo(opContext, dataset, false);

    // Verify S3 delete was attempted
    Mockito.verify(mockObjectStorageClient, Mockito.times(1))
        .deleteObject(new ObjectStorageReference("test-bucket", "test-key"));

    // Verify file entity was still soft-deleted despite S3 failure to avoid leaving entity in limbo
    Mockito.verify(mockEntityService, Mockito.times(1))
        .ingestProposal(
            any(OperationContext.class),
            Mockito.any(MetadataChangeProposal.class),
            Mockito.any(AuditStamp.class),
            eq(true));

    // Verify the response includes the file count
    assertEquals(1, (int) response.getTotal());
  }

  /**
   * Tests that deleteReferencesTo processes ALL related entities across multiple scroll pages.
   * Simulates a real-world scenario where scroll-based pagination returns results in batches via
   * PIT + search_after cursors.
   *
   * <p>This verifies the fix for a bug where offset-based pagination caused stalls when deleting
   * entities referenced by >5000 entities, as graph edge deletions between iterations shifted the
   * result window.
   */
  @Test
  public void testDeleteReferencesToProcessesAllBatchesWhenTotalExceedsBatchSize()
      throws URISyntaxException {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    EntitySearchService mockSearchService = Mockito.mock(EntitySearchService.class);
    GraphService mockGraphService = Mockito.mock(GraphService.class);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(mockGraphService)
            .searchService(mockSearchService)
            .build();

    final Urn tagUrn = UrnUtils.getUrn("urn:li:tag:stress-hot-tag-1");
    final String tagUrnStr = tagUrn.toString();

    // Create two batches of related entities (simulating scroll pages)
    ImmutableList<RelatedEntities> batch1Entities =
        ImmutableList.of(
            incomingRelation(
                "TaggedWith",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t1,PROD)",
                tagUrnStr),
            incomingRelation(
                "TaggedWith",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t2,PROD)",
                tagUrnStr),
            incomingRelation(
                "TaggedWith",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t3,PROD)",
                tagUrnStr));

    ImmutableList<RelatedEntities> batch2Entities =
        ImmutableList.of(
            incomingRelation(
                "TaggedWith",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t4,PROD)",
                tagUrnStr),
            incomingRelation(
                "TaggedWith",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t5,PROD)",
                tagUrnStr),
            incomingRelation(
                "TaggedWith",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t6,PROD)",
                tagUrnStr));

    // First scroll page: returns batch1 (3 entities), total=6, scrollId to continue
    RelatedEntitiesScrollResult firstResult = scrollGraphResult(6, "scroll-1", batch1Entities);

    // Second scroll page: returns batch2 (3 entities), no more pages (scrollId=null)
    RelatedEntitiesScrollResult secondResult = scrollGraphResult(6, null, batch2Entities);

    Mockito.when(
            mockGraphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", tagUrnStr)),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(firstResult, secondResult);

    // Mock empty results for search-based references (files, subscriptions, forms)
    ScrollResult emptyScrollResult = new ScrollResult();
    emptyScrollResult.setEntities(new SearchEntityArray());
    emptyScrollResult.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.any(),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.any(),
                Mockito.any(),
                Mockito.any(),
                Mockito.anyInt()))
        .thenReturn(emptyScrollResult);

    // Mock entity lookups for getRelatedAspectStream (called during initial result processing).
    // Return null to simulate entities that were concurrently deleted during cascade.
    Mockito.when(
            mockEntityService.getEntityV2(
                any(OperationContext.class),
                Mockito.anyString(),
                Mockito.any(Urn.class),
                Mockito.anySet()))
        .thenReturn(null);

    final DeleteReferencesResponse response =
        deleteEntityService.deleteReferencesTo(opContext, tagUrn, false);

    // The critical assertion: the total reported should include ALL entities (6)
    assertEquals(6, (int) response.getTotal());

    // Capture scrollId arguments to verify cursor forwarding between pages
    @SuppressWarnings("unchecked")
    ArgumentCaptor<String> scrollIdCaptor = ArgumentCaptor.forClass(String.class);
    Mockito.verify(mockGraphService, Mockito.times(2))
        .scrollRelatedEntities(
            any(OperationContext.class),
            nullable(Set.class),
            eq(newFilter("urn", tagUrnStr)),
            nullable(Set.class),
            eq(EMPTY_FILTER),
            eq(ImmutableSet.of()),
            eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
            eq(Edge.EDGE_SORT_CRITERION),
            scrollIdCaptor.capture(),
            eq("5m"),
            eq(1000),
            nullable(Long.class),
            nullable(Long.class));

    // 1st call: scrollId=null (initial fetch)
    // 2nd call: scrollId="scroll-1" (forwarded from first result)
    List<String> capturedScrollIds = scrollIdCaptor.getAllValues();
    assertEquals(2, capturedScrollIds.size());
    assertEquals(null, capturedScrollIds.get(0));
    assertEquals("scroll-1", capturedScrollIds.get(1));
  }

  /**
   * Tests that errors during reference deletion are logged with structured context via
   * handleError(), not silently swallowed.
   *
   * <p>handleError() was a NO-OP since the class was created. This was never discovered because:
   *
   * <ul>
   *   <li>It is private with zero observable side effects — no test could detect its absence
   *   <li>No test triggered an error path through deleteReference() — all tests used happy paths
   *   <li>At small scale (&lt;5000 entities) cascades succeed even with some silent failures
   *   <li>The fire-and-forget async pattern in GraphQL resolvers means errors never propagate to
   *       callers — the mutation returns true before the cascade starts
   *   <li>The 5 callers of handleError() each have their own log.error() before calling it, so
   *       individual errors DO appear in logs — but the structured error context (reason enum,
   *       entity URNs, aspect names) passed to handleError() is discarded, making it impossible to
   *       aggregate, alert on, or count reference cleanup failures
   * </ul>
   */
  @Test
  public void testHandleErrorLogsStructuredContext() throws URISyntaxException {
    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    EntitySearchService mockSearchService = Mockito.mock(EntitySearchService.class);
    GraphService mockGraphService = Mockito.mock(GraphService.class);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(mockGraphService)
            .searchService(mockSearchService)
            .build();

    final Urn tagUrn = UrnUtils.getUrn("urn:li:tag:orphan-test");

    // One related entity that will hit the error path
    final String tagUrnStr = tagUrn.toString();
    ImmutableList<RelatedEntities> entities =
        ImmutableList.of(
            incomingRelation(
                "TaggedWith",
                "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t1,PROD)",
                tagUrnStr));

    RelatedEntitiesScrollResult relatedResult = scrollGraphResult(1, null, entities);

    Mockito.when(
            mockGraphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", tagUrnStr)),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(relatedResult);

    ScrollResult emptyScrollResult = new ScrollResult();
    emptyScrollResult.setEntities(new SearchEntityArray());
    emptyScrollResult.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.any(),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.any(),
                Mockito.any(),
                Mockito.any(),
                Mockito.anyInt()))
        .thenReturn(emptyScrollResult);

    // getEntityV2 returns null → getAspectsReferringTo returns empty → handleError called
    // with ENTITY_SERVICE_ASPECT_NOT_FOUND
    Mockito.when(
            mockEntityService.getEntityV2(
                any(OperationContext.class),
                Mockito.anyString(),
                Mockito.any(Urn.class),
                Mockito.anySet()))
        .thenReturn(null);

    // Capture logs to verify handleError produces a WARN with structured error context
    ch.qos.logback.classic.Logger serviceLogger =
        (ch.qos.logback.classic.Logger)
            org.slf4j.LoggerFactory.getLogger(DeleteEntityService.class);
    ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> logAppender =
        new ch.qos.logback.core.read.ListAppender<>();
    logAppender.start();
    serviceLogger.addAppender(logAppender);

    try {
      deleteEntityService.deleteReferencesTo(opContext, tagUrn, false);

      // handleError should log at WARN with the error reason
      boolean foundHandleErrorLog =
          logAppender.list.stream()
              .anyMatch(
                  event ->
                      event.getLevel() == ch.qos.logback.classic.Level.WARN
                          && event.getFormattedMessage() != null
                          && event.getFormattedMessage().contains("deleteReference error"));
      assertTrue(
          foundHandleErrorLog,
          "Expected handleError to log a WARN containing 'deleteReference error'. "
              + "Actual WARN/ERROR messages: "
              + logAppender.list.stream()
                  .filter(
                      e ->
                          e.getLevel() == ch.qos.logback.classic.Level.WARN
                              || e.getLevel() == ch.qos.logback.classic.Level.ERROR)
                  .map(e -> e.getLevel() + ": " + e.getFormattedMessage())
                  .collect(java.util.stream.Collectors.joining("\n")));
    } finally {
      serviceLogger.detachAppender(logAppender);
    }
  }

  /**
   * Verifies that MCPs generated during deleteReferencesTo carry cascade operation IDs in their
   * SystemMetadata for downstream Kafka correlation. Tests both the search-ref phase (forms
   * cleanup) and the graph-ref phase (updateAspect). Also verifies that cascade metrics are
   * emitted.
   */
  @Test
  public void testCascadeIdPropagatedOnMCPs() {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    MetricUtils metricUtils = MetricUtils.builder().registry(meterRegistry).build();

    EntityService<?> mockEntityService = Mockito.mock(EntityService.class);
    EntitySearchService mockSearchService = Mockito.mock(EntitySearchService.class);
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(mockEntityService)
            .graphService(_graphService)
            .searchService(mockSearchService)
            .metricUtils(metricUtils)
            .build();

    final Urn dataset = UrnUtils.toDatasetUrn("snowflake", "test", "DEV");
    final Urn form = UrnUtils.getUrn("urn:li:form:cascade-test");

    // Mock file entity searches to return empty results
    ScrollResult emptyFileScrollResult = new ScrollResult();
    emptyFileScrollResult.setEntities(new SearchEntityArray());
    emptyFileScrollResult.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set != null && set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.any(),
                Mockito.any(),
                Mockito.eq("5m"),
                Mockito.anyInt()))
        .thenReturn(emptyFileScrollResult);

    // Mock search scroll returning one dataset referencing the form
    ScrollResult scrollResult = new ScrollResult();
    SearchEntityArray entities = new SearchEntityArray();
    SearchEntity searchEntity = new SearchEntity();
    searchEntity.setEntity(dataset);
    entities.add(searchEntity);
    scrollResult.setEntities(entities);
    scrollResult.setNumEntities(1);
    scrollResult.setScrollId("1");
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set == null || !set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(null),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(scrollResult);

    // Second scroll page returns empty (end of results)
    ScrollResult scrollResult2 = new ScrollResult();
    scrollResult2.setNumEntities(0);
    Mockito.when(
            mockSearchService.structuredScroll(
                Mockito.any(OperationContext.class),
                Mockito.argThat(
                    set -> set == null || !set.contains(Constants.DATAHUB_FILE_ENTITY_NAME)),
                Mockito.eq("*"),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq("1"),
                Mockito.eq("5m"),
                Mockito.eq(1000)))
        .thenReturn(scrollResult2);

    // Mock forms aspect on the dataset
    Forms formsAspect = new Forms();
    FormAssociationArray incompleteForms = new FormAssociationArray();
    FormAssociation formAssociation = new FormAssociation();
    formAssociation.setUrn(form);
    incompleteForms.add(formAssociation);
    formsAspect.setIncompleteForms(incompleteForms);
    formsAspect.setCompletedForms(new FormAssociationArray());
    formsAspect.setVerifications(new FormVerificationAssociationArray());
    Mockito.when(
            mockEntityService.getLatestAspect(
                Mockito.any(OperationContext.class), Mockito.eq(dataset), Mockito.eq("forms")))
        .thenReturn(formsAspect);

    // No graph relationships for this form
    Mockito.when(
            _graphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", form.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1000),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(emptyScrollGraphResult());

    // Execute the deletion
    deleteEntityService.deleteReferencesTo(opContext, form, false);

    // Capture the MCP that was ingested for the search-ref cleanup
    ArgumentCaptor<MetadataChangeProposal> mcpCaptor =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    Mockito.verify(mockEntityService, Mockito.atLeastOnce())
        .ingestProposal(
            any(), mcpCaptor.capture(), Mockito.any(AuditStamp.class), Mockito.eq(true));

    // Verify cascade operation ID is present on the MCP's SystemMetadata
    MetadataChangeProposal capturedMcp = mcpCaptor.getValue();
    SystemMetadata systemMetadata = capturedMcp.getSystemMetadata();
    assertNotNull(systemMetadata, "MCP should have SystemMetadata set");
    assertNotNull(systemMetadata.getProperties(), "SystemMetadata should have properties");
    assertTrue(
        systemMetadata
            .getProperties()
            .containsKey(CascadeOperationContext.SYSTEM_METADATA_CASCADE_ID_KEY),
        "SystemMetadata should contain cascadeOperationId");
    String cascadeId =
        systemMetadata.getProperties().get(CascadeOperationContext.SYSTEM_METADATA_CASCADE_ID_KEY);
    assertNotNull(cascadeId, "cascadeOperationId should not be null");
    assertFalse(cascadeId.isEmpty(), "cascadeOperationId should not be empty");

    // Verify cascade metrics were emitted
    assertNotNull(
        meterRegistry
            .find("datahub.cascade.duration")
            .tag("operation_type", "deleteReferencesTo")
            .timer(),
        "cascade duration timer should be emitted");
    assertNotNull(
        meterRegistry
            .find("datahub.cascade.entities_processed")
            .tag("operation_type", "deleteReferencesTo")
            .counter(),
        "cascade entities_processed counter should be emitted");
  }

  /** The sample is one page of the requested size, read for its entities, and then closed. */
  @Test
  public void testSampleGraphReferrersReadsOnePageAndClosesTheScroll() {
    GraphService mockGraphService = Mockito.mock(GraphService.class);
    DeleteEntityService service =
        DeleteEntityService.builder()
            .entityService(Mockito.mock(EntityService.class))
            .graphService(mockGraphService)
            .searchService(Mockito.mock(EntitySearchService.class))
            .build();
    final Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)");
    final List<RelatedEntities> page =
        List.of(
            incomingRelation("OwnedBy", "urn:li:corpuser:a", urn.toString()),
            incomingRelation("TaggedWith", "urn:li:dataset:b", urn.toString()));

    Mockito.when(
            mockGraphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", urn.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(10),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(scrollGraphResult(2, "scroll-1", page));

    final List<RelatedEntity> sample = service.sampleGraphReferrers(opContext, urn, 10);

    assertEquals(
        sample.stream().map(RelatedEntity::getUrn).toList(),
        List.of("urn:li:corpuser:a", "urn:li:dataset:b"));
    Mockito.verify(mockGraphService).closeRelatedEntitiesScroll(opContext, "scroll-1");
  }

  /** The count is the scroll total, and the page that produced it is closed. */
  @Test
  public void testCountGraphReferrersReadsTheTotalAndClosesTheScroll() {
    GraphService mockGraphService = Mockito.mock(GraphService.class);
    DeleteEntityService service =
        DeleteEntityService.builder()
            .entityService(Mockito.mock(EntityService.class))
            .graphService(mockGraphService)
            .searchService(Mockito.mock(EntitySearchService.class))
            .build();
    final Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)");

    Mockito.when(
            mockGraphService.scrollRelatedEntities(
                any(OperationContext.class),
                nullable(Set.class),
                eq(newFilter("urn", urn.toString())),
                nullable(Set.class),
                eq(EMPTY_FILTER),
                eq(ImmutableSet.of()),
                eq(newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING)),
                eq(Edge.EDGE_SORT_CRITERION),
                nullable(String.class),
                eq("5m"),
                eq(1),
                nullable(Long.class),
                nullable(Long.class)))
        .thenReturn(scrollGraphResult(7, "scroll-1", ImmutableList.of()));

    assertEquals(service.countGraphReferrers(opContext, urn), 7);
    Mockito.verify(mockGraphService).closeRelatedEntitiesScroll(opContext, "scroll-1");
    Mockito.verify(mockGraphService, Mockito.never())
        .scrollRelatedEntities(
            any(OperationContext.class),
            nullable(Set.class),
            any(Filter.class),
            nullable(Set.class),
            any(Filter.class),
            any(),
            any(),
            any(),
            nullable(String.class),
            any(),
            eq(1000),
            nullable(Long.class),
            nullable(Long.class));
  }
}
