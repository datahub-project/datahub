package com.linkedin.metadata.client;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.GetMode;
import com.linkedin.data.template.RequiredFieldNotPresentException;
import com.linkedin.dataset.DatasetProfile;
import com.linkedin.domain.Domains;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.entity.client.EntityClientConfig;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.config.cache.client.EntityClientCacheConfig;
import com.linkedin.metadata.entity.DeleteCeiling;
import com.linkedin.metadata.entity.DeleteEntityService;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.GraphReferenceLimitExceededException;
import com.linkedin.metadata.entity.GraphReferenceOverLimit;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.RollbackResult;
import com.linkedin.metadata.entity.RollbackRunResult;
import com.linkedin.metadata.entity.UpdateAspectResult;
import com.linkedin.metadata.entity.ebean.batch.AttributedActorHeaders;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.ProposedItem;
import com.linkedin.metadata.entity.validation.UnknownReferenceAddedException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.LineageSearchService;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.client.CachingEntitySearchService;
import com.linkedin.metadata.service.HardDeleteDispatcher;
import com.linkedin.metadata.service.HardDeleteRequest;
import com.linkedin.metadata.service.RollbackService;
import com.linkedin.metadata.service.async.delete.PartialHardDeleteException;
import com.linkedin.metadata.service.async.delete.ReliableHardDelete;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class JavaEntityClientTest {

  private EntityService<?> _entityService;
  private DeleteEntityService _deleteEntityService;
  private EntitySearchService _entitySearchService;
  private CachingEntitySearchService _cachingEntitySearchService;
  private SearchService _searchService;
  private LineageSearchService _lineageSearchService;
  private TimeseriesAspectService _timeseriesAspectService;
  private EventProducer _eventProducer;
  private MetricUtils _metricUtils;
  private RollbackService rollbackService;
  private OperationContext opContext;

  @BeforeMethod
  public void setupTest() {
    _entityService = mock(EntityService.class);
    _deleteEntityService = mock(DeleteEntityService.class);
    _entitySearchService = mock(EntitySearchService.class);
    _cachingEntitySearchService = mock(CachingEntitySearchService.class);
    _searchService = mock(SearchService.class);
    _lineageSearchService = mock(LineageSearchService.class);
    _timeseriesAspectService = mock(TimeseriesAspectService.class);
    rollbackService = mock(RollbackService.class);
    _eventProducer = mock(EventProducer.class);
    _metricUtils = mock(MetricUtils.class);
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();
  }

  private JavaEntityClient getJavaEntityClient() {
    return getJavaEntityClient(EntityClientConfig.builder().batchGetV2Size(1).build());
  }

  private JavaEntityClient getJavaEntityClient(EntityClientConfig config) {
    return new JavaEntityClient(
        _entityService,
        _deleteEntityService,
        _entitySearchService,
        _cachingEntitySearchService,
        _searchService,
        _lineageSearchService,
        _timeseriesAspectService,
        rollbackService,
        _eventProducer,
        config,
        _metricUtils);
  }

  /** Each proposal is its own ingest batch. */
  private JavaEntityClient getJavaEntityClientIngestingOneProposalPerBatch() {
    return getJavaEntityClient(
        EntityClientConfig.builder().batchGetV2Size(1).batchIngestSize(1).build());
  }

  private JavaEntityClient getJavaEntityClient(HardDeleteService hardDeleteService) {
    return new JavaEntityClient(
        _entityService,
        _deleteEntityService,
        _entitySearchService,
        _cachingEntitySearchService,
        _searchService,
        _lineageSearchService,
        _timeseriesAspectService,
        rollbackService,
        _eventProducer,
        EntityClientConfig.builder().batchGetV2Size(1).build(),
        _metricUtils,
        hardDeleteService);
  }

  private HardDeleteService hardDeleteService(
      final boolean reliableHardDelete,
      final HardDeleteDispatcher dispatcher,
      final GraphReferenceOverLimit overLimit) {
    return new HardDeleteService(
        _entityService,
        _deleteEntityService,
        _timeseriesAspectService,
        new ReliableHardDelete(_entityService, reliableHardDelete),
        dispatcher,
        100,
        overLimit,
        List::of);
  }

  /** Without the service (system-update, tests): today's code. */
  @Test
  void testDeletesWithoutTheServiceRunTodaysCode() throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:tag:noService");
    JavaEntityClient client = getJavaEntityClient();

    client.deleteEntity(opContext, urn);
    client.deleteEntityReferences(opContext, urn);

    verify(_entityService).deleteUrn(opContext, urn);
    verify(_deleteEntityService).deleteReferencesTo(opContext, urn, false);
  }

  /** Without the service the entity is deleted at once; the references wait for the cleanup. */
  @Test
  void testDeleteReferencesThenEntityWithoutTheServiceLeavesReferencesToTheCleanup()
      throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:tag:noServiceThenReferences");

    EntityClient.ReferencesCleanup references =
        getJavaEntityClient().deleteReferencesThenEntity(opContext, urn);

    verify(_entityService).deleteUrn(opContext, urn);
    verifyNoInteractions(_deleteEntityService);

    references.run();

    verify(_deleteEntityService).deleteReferencesTo(opContext, urn, false);
  }

  @Test
  void testDeleteEntityDelegatesToTheService() throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:tag:delegates");
    HardDeleteService hardDeleteService = mock(HardDeleteService.class);

    getJavaEntityClient(hardDeleteService).deleteEntity(opContext, urn);

    verify(hardDeleteService).deleteEntity(opContext, urn);
    verify(_entityService, never()).deleteUrn(any(OperationContext.class), any(Urn.class));
  }

  /**
   * The system client offers its hard deletes to the service too. Before, it was built without one,
   * so every service on the system client (data products and others) hard-deleted in-process.
   */
  @Test
  void testTheSystemClientDeletesThroughTheService() throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:tag:systemClient");
    HardDeleteService hardDeleteService = mock(HardDeleteService.class);
    SystemJavaEntityClient client =
        new SystemJavaEntityClient(
            _entityService,
            _deleteEntityService,
            _entitySearchService,
            _cachingEntitySearchService,
            _searchService,
            _lineageSearchService,
            _timeseriesAspectService,
            rollbackService,
            _eventProducer,
            new EntityClientCacheConfig(),
            EntityClientConfig.builder().batchGetV2Size(1).build(),
            _metricUtils,
            hardDeleteService);

    client.deleteEntity(opContext, urn);

    verify(hardDeleteService).deleteEntity(opContext, urn);
    verify(_entityService, never()).deleteUrn(any(OperationContext.class), any(Urn.class));
  }

  /**
   * A refused submit reaches the system client's caller as a failure: nothing is deleted in-process
   * instead. The hard-delete dispatcher throws when the delete it took cannot be submitted.
   */
  @Test
  void testTheSystemClientThrowsWhenTheDispatcherRefusesTheDelete() {
    Urn urn = UrnUtils.getUrn("urn:li:tag:systemClientRefused");
    DeleteCeiling ceiling = new DeleteCeiling(Map.of("tagKey", 1L), 1L);
    when(_entityService.captureDeleteCeiling(opContext, urn)).thenReturn(Optional.of(ceiling));
    HardDeleteDispatcher dispatcher = mock(HardDeleteDispatcher.class);
    when(dispatcher.dispatch(any(), any())).thenThrow(new IllegalStateException("refused"));
    SystemJavaEntityClient client =
        new SystemJavaEntityClient(
            _entityService,
            _deleteEntityService,
            _entitySearchService,
            _cachingEntitySearchService,
            _searchService,
            _lineageSearchService,
            _timeseriesAspectService,
            rollbackService,
            _eventProducer,
            new EntityClientCacheConfig(),
            EntityClientConfig.builder().batchGetV2Size(1).build(),
            _metricUtils,
            hardDeleteService(true, dispatcher, GraphReferenceOverLimit.SKIP));

    assertThrows(IllegalStateException.class, () -> client.deleteEntity(opContext, urn));
    verify(_entityService, never()).deleteUrn(any(OperationContext.class), any(Urn.class));
    verify(_entityService, never())
        .deleteUrn(any(OperationContext.class), any(Urn.class), any(DeleteCeiling.class));
  }

  @Test
  void testDeleteEntityFailureDoesNotFallBackToInlineDelete() {
    Urn urn = UrnUtils.getUrn("urn:li:tag:serviceFails");
    HardDeleteService hardDeleteService = mock(HardDeleteService.class);
    when(hardDeleteService.deleteEntity(opContext, urn))
        .thenThrow(new IllegalStateException("failed"));

    JavaEntityClient client = getJavaEntityClient(hardDeleteService);

    assertThrows(IllegalStateException.class, () -> client.deleteEntity(opContext, urn));
    verify(_entityService, never()).deleteUrn(any(OperationContext.class), any(Urn.class));
  }

  /**
   * Declined: graph references and the entity are deleted before this returns. The remaining
   * references wait for the caller, and those are retried. Offered once.
   */
  @Test
  void testDeleteReferencesThenEntityDeclinedRunsBothHereAfterOneOffer() throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:tag:bothDeclined");
    DeleteCeiling ceiling = new DeleteCeiling(Map.of("tagKey", 1L), 1L);
    HardDeleteDispatcher dispatcher = mock(HardDeleteDispatcher.class);
    doReturn(HardDeleteDispatcher.Offer.of(HardDeleteDispatcher.Outcome.DECLINED))
        .when(dispatcher)
        .offer(any(), any());
    when(_entityService.captureDeleteCeiling(opContext, urn)).thenReturn(Optional.of(ceiling));
    when(_entityService.deleteUrn(opContext, urn, ceiling))
        .thenReturn(
            new RollbackRunResult(
                List.of(),
                1,
                List.of(
                    new RollbackResult(
                        urn,
                        "tag",
                        "tagKey",
                        null,
                        null,
                        null,
                        null,
                        ChangeType.DELETE,
                        true,
                        0))));
    when(_deleteEntityService.deleteReferencesTo(opContext, urn, List.of(), true))
        .thenThrow(new IllegalArgumentException("transient"))
        .thenReturn(null);

    EntityClient.ReferencesCleanup references =
        getJavaEntityClient(hardDeleteService(true, dispatcher, GraphReferenceOverLimit.SKIP))
            .deleteReferencesThenEntity(opContext, urn);

    verify(dispatcher, times(1)).offer(any(), any());
    verify(dispatcher).offer(opContext, HardDeleteRequest.entityAndReferences(urn, ceiling));
    final InOrder inOrder = inOrder(_deleteEntityService, _entityService);
    inOrder.verify(_entityService).validateKeyDelete(opContext, urn);
    inOrder.verify(_deleteEntityService).countGraphReferrers(opContext, urn);
    inOrder.verify(_deleteEntityService).deleteGraphReferences(opContext, urn);
    inOrder.verify(_entityService).deleteUrn(opContext, urn, ceiling);
    verify(_deleteEntityService, never()).deleteReferencesTo(opContext, urn, List.of(), true);
    assertEquals(references.choice(), EntityClient.ReferencesCleanup.Choice.REFERENCES_THEN_ENTITY);

    references.run();

    inOrder
        .verify(_deleteEntityService, times(2))
        .deleteReferencesTo(opContext, urn, List.of(), true);
    verify(_deleteEntityService, never()).deleteReferencesTo(opContext, urn, false);
  }

  /** Over the limit, when skipping, the entity goes without its graph references. */
  @Test
  void testDeleteReferencesThenEntityOverTheLimitSkipsTheGraphReferences() throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:tag:overLimitSkipped");
    DeleteCeiling ceiling = new DeleteCeiling(Map.of("tagKey", 1L), 1L);
    when(_entityService.captureDeleteCeiling(opContext, urn)).thenReturn(Optional.of(ceiling));
    when(_deleteEntityService.countGraphReferrers(opContext, urn)).thenReturn(101);
    when(_entityService.deleteUrn(opContext, urn, ceiling))
        .thenReturn(
            new RollbackRunResult(
                List.of(),
                1,
                List.of(
                    new RollbackResult(
                        urn,
                        "tag",
                        "tagKey",
                        null,
                        null,
                        null,
                        null,
                        ChangeType.DELETE,
                        true,
                        0))));

    EntityClient.ReferencesCleanup references =
        getJavaEntityClient(hardDeleteService(true, null, GraphReferenceOverLimit.SKIP))
            .deleteReferencesThenEntity(opContext, urn);

    assertEquals(references.choice(), EntityClient.ReferencesCleanup.Choice.ENTITY_ONLY);
    verify(_entityService).deleteUrn(opContext, urn, ceiling);
    verify(_deleteEntityService, never()).deleteGraphReferences(any(), any());
  }

  /**
   * Over the limit, when refusing, the delete is refused once with nothing removed, not retried.
   */
  @Test
  void testDeleteReferencesThenEntityOverTheLimitIsRefusedWithoutRetry() throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:tag:overLimit");
    DeleteCeiling ceiling = new DeleteCeiling(Map.of("tagKey", 1L), 1L);
    when(_entityService.captureDeleteCeiling(opContext, urn)).thenReturn(Optional.of(ceiling));
    when(_deleteEntityService.countGraphReferrers(opContext, urn)).thenReturn(101);

    assertThrows(
        GraphReferenceLimitExceededException.class,
        () ->
            getJavaEntityClient(hardDeleteService(true, null, GraphReferenceOverLimit.REFUSE))
                .deleteReferencesThenEntity(opContext, urn));

    verify(_deleteEntityService, times(1)).countGraphReferrers(opContext, urn);
    verify(_entityService, never()).deleteUrn(any(), any(), any(DeleteCeiling.class));
    verify(_deleteEntityService, never()).deleteGraphReferences(any(), any());
    verify(_deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean(), anyList());
    verify(_deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
  }

  /**
   * A bounded delete that leaves the entity (written to while it was deleted) is attempted once:
   * retrying would delete against the same captured versions and fail the same way.
   */
  @Test
  void testDeleteReferencesThenEntityPartialDeleteIsNotRetried() throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:tag:partialDelete");
    DeleteCeiling ceiling = new DeleteCeiling(Map.of("tagKey", 1L), 1L);
    when(_entityService.captureDeleteCeiling(opContext, urn)).thenReturn(Optional.of(ceiling));
    when(_entityService.deleteUrn(opContext, urn, ceiling))
        .thenReturn(new RollbackRunResult(List.of(), 0, List.of()));

    assertThrows(
        PartialHardDeleteException.class,
        () ->
            getJavaEntityClient(hardDeleteService(true, null, GraphReferenceOverLimit.SKIP))
                .deleteReferencesThenEntity(opContext, urn));

    verify(_entityService, times(1)).deleteUrn(opContext, urn, ceiling);
  }

  /** Taken: nothing runs here, now or when the caller runs the cleanup. */
  @Test
  void testDeleteReferencesThenEntityTakenRunsNothingHere() throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:tag:bothTaken");
    DeleteCeiling ceiling = new DeleteCeiling(Map.of("tagKey", 1L), 1L);
    HardDeleteDispatcher dispatcher = mock(HardDeleteDispatcher.class);
    doReturn(HardDeleteDispatcher.Offer.of(HardDeleteDispatcher.Outcome.QUEUED))
        .when(dispatcher)
        .offer(any(), any());
    when(_entityService.captureDeleteCeiling(opContext, urn)).thenReturn(Optional.of(ceiling));

    EntityClient.ReferencesCleanup references =
        getJavaEntityClient(hardDeleteService(false, dispatcher, GraphReferenceOverLimit.SKIP))
            .deleteReferencesThenEntity(opContext, urn);
    references.run();

    // Callers use this to hold back work that must follow a completed delete.
    assertTrue(references.handedOff());
    verify(_entityService, never()).deleteUrn(any(OperationContext.class), any(Urn.class));
    verifyNoInteractions(_deleteEntityService);
  }

  @Test
  void testSuccessWithNoRetries() {
    JavaEntityClient client = getJavaEntityClient();
    Supplier<Object> mockSupplier = mock(Supplier.class);

    when(mockSupplier.get()).thenReturn(42);

    assertEquals(client.withRetry(mockSupplier, null), 42);
    verify(mockSupplier, times(1)).get();
    verify(_metricUtils, times(0)).increment(any(), anyDouble());
  }

  @Test
  void testSuccessAfterMultipleRetries() {
    JavaEntityClient client = getJavaEntityClient();
    Supplier<Object> mockSupplier = mock(Supplier.class);
    Exception e = new IllegalArgumentException();

    when(mockSupplier.get()).thenThrow(e).thenThrow(e).thenThrow(e).thenReturn(42);

    assertEquals(client.withRetry(mockSupplier, "test"), 42);
    verify(mockSupplier, times(4)).get();
    verify(_metricUtils, times(3))
        .increment(eq(client.getClass()), eq("test_exception_" + e.getClass().getName()), eq(1d));
  }

  @Test
  void testThrowAfterMultipleRetries() {
    JavaEntityClient client = getJavaEntityClient();
    Supplier<Object> mockSupplier = mock(Supplier.class);
    Exception e = new IllegalArgumentException();

    when(mockSupplier.get()).thenThrow(e).thenThrow(e).thenThrow(e).thenThrow(e);

    assertThrows(IllegalArgumentException.class, () -> client.withRetry(mockSupplier, "test"));
    verify(mockSupplier, times(4)).get();
    verify(_metricUtils, times(4))
        .increment(eq(client.getClass()), eq("test_exception_" + e.getClass().getName()), eq(1d));
  }

  @Test
  void testThrowAfterNonRetryableException() {
    JavaEntityClient client = getJavaEntityClient();
    Supplier<Object> mockSupplier = mock(Supplier.class);
    Exception e = new RequiredFieldNotPresentException("test");

    when(mockSupplier.get()).thenThrow(e);

    assertThrows(
        RequiredFieldNotPresentException.class, () -> client.withRetry(mockSupplier, null));
    verify(mockSupplier, times(1)).get();
    verify(_metricUtils, times(1))
        .increment(eq(client.getClass()), eq("exception_" + e.getClass().getName()), eq(1d));
  }

  @Test
  void tesIngestOrderingWithProposedItem() throws RemoteInvocationException {
    JavaEntityClient client = getJavaEntityClient();
    Urn testUrn = UrnUtils.getUrn("urn:li:container:orderingTest");
    AuditStamp auditStamp = AuditStampUtils.createDefaultAuditStamp();
    MetadataChangeProposal mcp =
        new MetadataChangeProposal()
            .setEntityUrn(testUrn)
            .setAspectName("status")
            .setEntityType("container")
            .setChangeType(ChangeType.UPSERT)
            .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(true)));

    when(_entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenReturn(
            List.<IngestResult>of(
                // Misc - unrelated urn
                IngestResult.builder()
                    .urn(UrnUtils.getUrn("urn:li:container:domains"))
                    .request(
                        ChangeItemImpl.builder()
                            .entitySpec(
                                opContext
                                    .getEntityRegistry()
                                    .getEntitySpec(Constants.CONTAINER_ENTITY_NAME))
                            .aspectSpec(
                                opContext
                                    .getEntityRegistry()
                                    .getEntitySpec(Constants.CONTAINER_ENTITY_NAME)
                                    .getAspectSpec(Constants.DOMAINS_ASPECT_NAME))
                            .changeType(ChangeType.UPSERT)
                            .urn(UrnUtils.getUrn("urn:li:container:domains"))
                            .aspectName("domains")
                            .recordTemplate(new Domains().setDomains(new UrnArray()))
                            .auditStamp(auditStamp)
                            .build(opContext.getAspectRetriever()))
                    .isUpdate(true)
                    .publishedMCL(true)
                    .sqlCommitted(true)
                    .build(),
                // Side effect - unrelated urn
                IngestResult.builder()
                    .urn(UrnUtils.getUrn("urn:li:container:sideEffect"))
                    .request(
                        ChangeItemImpl.builder()
                            .entitySpec(
                                opContext
                                    .getEntityRegistry()
                                    .getEntitySpec(Constants.CONTAINER_ENTITY_NAME))
                            .aspectSpec(
                                opContext
                                    .getEntityRegistry()
                                    .getEntitySpec(Constants.CONTAINER_ENTITY_NAME)
                                    .getAspectSpec(Constants.STATUS_ASPECT_NAME))
                            .changeType(ChangeType.UPSERT)
                            .urn(UrnUtils.getUrn("urn:li:container:sideEffect"))
                            .aspectName("status")
                            .recordTemplate(new Status().setRemoved(false))
                            .auditStamp(auditStamp)
                            .build(opContext.getAspectRetriever()))
                    .isUpdate(true)
                    .publishedMCL(true)
                    .sqlCommitted(true)
                    .build(),
                // Expected response
                IngestResult.builder()
                    .urn(testUrn)
                    .request(
                        ProposedItem.builder()
                            .build(mcp, auditStamp, opContext.getEntityRegistry()))
                    .result(UpdateAspectResult.builder().mcp(mcp).urn(testUrn).build())
                    .isUpdate(true)
                    .publishedMCL(true)
                    .sqlCommitted(true)
                    .build()));

    String urnStr = client.ingestProposal(opContext, mcp, false);

    assertEquals(urnStr, "urn:li:container:orderingTest");
  }

  private AuditStamp ingestAndCaptureStamp(OperationContext callerContext)
      throws RemoteInvocationException {
    MetadataChangeProposal mcp =
        new MetadataChangeProposal()
            .setEntityUrn(UrnUtils.getUrn("urn:li:container:attributed"))
            .setAspectName("status")
            .setEntityType("container")
            .setChangeType(ChangeType.UPSERT)
            .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));
    AttributedActorHeaders.stamp(mcp, "urn:li:corpuser:alice");
    ArgumentCaptor<AspectsBatch> batch = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), batch.capture(), eq(false)))
        .thenReturn(List.of());

    getJavaEntityClient().ingestProposal(callerContext, mcp, false);

    return batch.getValue().getItems().iterator().next().getAuditStamp();
  }

  @Test
  void systemCallerHonorsAttributedActor() throws RemoteInvocationException {
    AuditStamp stamp = ingestAndCaptureStamp(opContext);

    assertEquals(stamp.getActor().toString(), "urn:li:corpuser:alice");
    assertEquals(
        stamp.getImpersonator().toString(),
        opContext.getSessionAuthentication().getActor().toUrnStr());
  }

  @Test
  void userCallerIgnoresAttributedActor() throws RemoteInvocationException {
    AuditStamp stamp =
        ingestAndCaptureStamp(
            TestOperationContexts.userContextNoSearchAuthorization(
                UrnUtils.getUrn("urn:li:corpuser:bob")));

    assertEquals(stamp.getActor().toString(), "urn:li:corpuser:bob");
    assertNull(stamp.getImpersonator(GetMode.NULL));
  }

  private static MetadataChangeProposal containerStatus(String id) {
    return new MetadataChangeProposal()
        .setEntityUrn(UrnUtils.getUrn("urn:li:container:" + id))
        .setAspectName("status")
        .setEntityType("container")
        .setChangeType(ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));
  }

  @Test
  void batchIngestProposalsReturningWrittenReportsOnlyCommittedAspects() throws Exception {
    MetadataChangeProposal committed = containerStatus("committed");
    MetadataChangeProposal notCommitted = containerStatus("notCommitted");
    Urn committedUrn = committed.getEntityUrn();
    Urn notCommittedUrn = notCommitted.getEntityUrn();
    AuditStamp auditStamp = AuditStampUtils.createDefaultAuditStamp();
    when(_entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenReturn(
            List.of(
                IngestResult.builder()
                    .urn(committedUrn)
                    .request(
                        ProposedItem.builder()
                            .build(committed, auditStamp, opContext.getEntityRegistry()))
                    .result(
                        UpdateAspectResult.builder()
                            .urn(committedUrn)
                            .newValue(new Status().setRemoved(false))
                            .auditStamp(auditStamp)
                            .build())
                    .sqlCommitted(true)
                    .build()))
        .thenReturn(
            List.of(
                IngestResult.builder()
                    .urn(notCommittedUrn)
                    .request(
                        ProposedItem.builder()
                            .build(notCommitted, auditStamp, opContext.getEntityRegistry()))
                    .sqlCommitted(false)
                    .build()));

    Map<Urn, EntityResponse> written =
        getJavaEntityClientIngestingOneProposalPerBatch()
            .batchIngestProposalsReturningWritten(opContext, List.of(committed, notCommitted));

    verify(_entityService, times(2))
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), eq(false));
    assertEquals(written.keySet(), Set.of(committedUrn));
    EnvelopedAspect status = written.get(committedUrn).getAspects().get("status");
    assertFalse(new Status(status.getValue().data()).isRemoved());
  }

  @Test
  void batchIngestProposalsReturningWrittenKeepsAnAcceptedBatchThatWroteNothingToSql()
      throws Exception {
    // The first batch is rejected whole; the second is accepted but reports no SQL-committed value,
    // as a timeseries aspect does. The call must not fail because `written` is empty.
    MetadataChangeProposal accepted = containerStatus("timeseriesLike");
    AuditStamp auditStamp = AuditStampUtils.createDefaultAuditStamp();
    when(_entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenReturn(
            List.of(
                IngestResult.builder()
                    .urn(accepted.getEntityUrn())
                    .request(
                        ProposedItem.builder()
                            .build(accepted, auditStamp, opContext.getEntityRegistry()))
                    .sqlCommitted(false)
                    .build()));

    Map<Urn, EntityResponse> written =
        getJavaEntityClientIngestingOneProposalPerBatch()
            .batchIngestProposalsReturningWritten(
                opContext, List.of(invalidOriginDatasetStatus(), accepted));

    assertTrue(written.isEmpty());
  }

  @Test
  void batchIngestProposalsReturningWrittenFailsWhenEveryBatchIsRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            getJavaEntityClientIngestingOneProposalPerBatch()
                .batchIngestProposalsReturningWritten(
                    opContext,
                    List.of(invalidOriginDatasetStatus(), invalidOriginDatasetStatus())));
    verify(_entityService, never())
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), anyBoolean());
  }

  @Test
  void batchIngestProposalsReturningWrittenSkipsACommittedResultWithoutAValue() throws Exception {
    MetadataChangeProposal proposal = containerStatus("noValue");
    Urn urn = proposal.getEntityUrn();
    AuditStamp auditStamp = AuditStampUtils.createDefaultAuditStamp();
    when(_entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenReturn(
            List.of(
                IngestResult.builder()
                    .urn(urn)
                    .request(
                        ProposedItem.builder()
                            .build(proposal, auditStamp, opContext.getEntityRegistry()))
                    .result(UpdateAspectResult.builder().urn(urn).auditStamp(auditStamp).build())
                    .sqlCommitted(true)
                    .build()));

    Map<Urn, EntityResponse> written =
        getJavaEntityClient().batchIngestProposalsReturningWritten(opContext, List.of(proposal));

    assertTrue(written.isEmpty());
  }

  @Test
  void ingestValidProposalsWritesTheValidOnesAndReturnsTheRest() throws Exception {
    MetadataChangeProposal valid = containerStatus("valid");
    MetadataChangeProposal invalid = containerStatus("invalid").setAspectName("notAnAspect");
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenReturn(List.of());

    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient().ingestValidProposals(opContext, List.of(valid, invalid));

    assertEquals(rejected.size(), 1);
    assertSame(rejected.get(0).getFirst(), invalid);
    assertEquals(
        written.getValue().getMCPItems().stream()
            .map(item -> item.getMetadataChangeProposal())
            .toList(),
        List.of(valid));
  }

  @Test
  void ingestValidProposalsWritesNothingWhenEveryProposalIsRejected() throws Exception {
    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient()
            .ingestValidProposals(
                opContext, List.of(containerStatus("invalid").setAspectName("notAnAspect")));

    assertEquals(rejected.size(), 1);
    verify(_entityService, never())
        .ingestProposal(any(OperationContext.class), any(), anyBoolean());
  }

  @Test
  void ingestValidProposalsRejectsOnlyTheProposalThatAddsAnUnknownReference() throws Exception {
    MetadataChangeProposal first = containerStatus("first");
    MetadataChangeProposal adding = containerStatus("adding");
    MetadataChangeProposal last = containerStatus("last");
    UnknownReferenceAddedException rejection = rejecting(adding);
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenThrow(rejection)
        .thenReturn(List.of());

    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient().ingestValidProposals(opContext, List.of(first, adding, last));

    assertEquals(rejected.size(), 1);
    assertSame(rejected.get(0).getFirst(), adding);
    assertSame(rejected.get(0).getSecond(), rejection);
    // The rest is written one proposal per write.
    assertEquals(
        written.getAllValues().stream().map(JavaEntityClientTest::proposalsOf).toList(),
        List.of(List.of(first, adding, last), List.of(first), List.of(last)));
  }

  @Test
  void ingestValidProposalsWritesTheRestOneAtATimeAfterARejection() throws Exception {
    // Two proposals add an unknown reference: after the first rejection the group isn't written
    // again, so the second costs one more single write, not another pass over the group.
    MetadataChangeProposal p1 = containerStatus("p1");
    MetadataChangeProposal adding1 = containerStatus("adding1");
    MetadataChangeProposal p2 = containerStatus("p2");
    MetadataChangeProposal adding2 = containerStatus("adding2");
    MetadataChangeProposal p3 = containerStatus("p3");
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenAnswer(
            invocation -> {
              for (MetadataChangeProposal mcp : proposalsOf(invocation.getArgument(1))) {
                if (mcp.equals(adding1) || mcp.equals(adding2)) {
                  throw rejecting(mcp);
                }
              }
              return List.of();
            });

    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient()
            .ingestValidProposals(opContext, List.of(p1, adding1, p2, adding2, p3));

    assertEquals(rejected.stream().map(Pair::getFirst).toList(), List.of(adding1, adding2));
    assertEquals(
        written.getAllValues().stream().map(JavaEntityClientTest::proposalsOf).toList(),
        List.of(
            List.of(p1, adding1, p2, adding2, p3),
            List.of(p1),
            List.of(p2),
            List.of(adding2),
            List.of(p3)));
  }

  @Test
  void ingestValidProposalsRejectsOnlyTheFailingProposalAfterARejection() throws Exception {
    // Once proposals are written one at a time, earlier ones are already committed: any failure,
    // including a reference a derived write adds, rejects only its own proposal.
    MetadataChangeProposal adding = containerStatus("adding");
    MetadataChangeProposal before = containerStatus("before");
    MetadataChangeProposal failing = containerStatus("failing");
    MetadataChangeProposal derived = containerStatus("derived");
    MetadataChangeProposal after = containerStatus("after");
    IllegalStateException failure = new IllegalStateException("write failed");
    UnknownReferenceAddedException derivedRejection = rejecting(containerStatus("side-effect"));
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenAnswer(
            invocation -> {
              List<MetadataChangeProposal> batch = proposalsOf(invocation.getArgument(1));
              if (batch.contains(adding)) {
                throw rejecting(adding);
              }
              if (batch.equals(List.of(failing))) {
                throw failure;
              }
              if (batch.equals(List.of(derived))) {
                throw derivedRejection;
              }
              return List.of();
            });

    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient()
            .ingestValidProposals(opContext, List.of(adding, before, failing, derived, after));

    assertEquals(rejected.stream().map(Pair::getFirst).toList(), List.of(adding, failing, derived));
    assertSame(rejected.get(1).getSecond(), failure);
    assertSame(rejected.get(2).getSecond(), derivedRejection);
    assertEquals(
        written.getAllValues().stream().map(JavaEntityClientTest::proposalsOf).toList(),
        List.of(
            List.of(adding, before, failing, derived, after),
            List.of(before),
            List.of(failing),
            List.of(derived),
            List.of(after)));
  }

  @Test
  void ingestValidProposalsRejectsOnlyTheProposalWhoseSingleWriteFailsToBuild() throws Exception {
    // Building a single write can fail too (it reads through the retriever context): that failure
    // rejects only its proposal, since the one before it is already written.
    MetadataChangeProposal adding = containerStatus("adding");
    MetadataChangeProposal before = containerStatus("before");
    MetadataChangeProposal failing = containerStatus("failing");
    MetadataChangeProposal after = containerStatus("after");
    IllegalStateException failure = new IllegalStateException("read failed");
    OperationContext failingNextBuild = spy(opContext);
    AtomicBoolean failNextBuild = new AtomicBoolean();
    doAnswer(
            invocation -> {
              if (failNextBuild.getAndSet(false)) {
                throw failure;
              }
              return invocation.callRealMethod();
            })
        .when(failingNextBuild)
        .getRetrieverContext();
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenAnswer(
            invocation -> {
              List<MetadataChangeProposal> batch = proposalsOf(invocation.getArgument(1));
              if (batch.contains(adding)) {
                throw rejecting(adding);
              }
              // The build of the next proposal, failing, fails.
              failNextBuild.set(batch.equals(List.of(before)));
              return List.of();
            });

    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient()
            .ingestValidProposals(failingNextBuild, List.of(adding, before, failing, after));

    assertEquals(rejected.stream().map(Pair::getFirst).toList(), List.of(adding, failing));
    assertSame(rejected.get(1).getSecond(), failure);
    assertEquals(
        written.getAllValues().stream().map(JavaEntityClientTest::proposalsOf).toList(),
        List.of(List.of(adding, before, failing, after), List.of(before), List.of(after)));
  }

  @DataProvider
  Object[][] nonRuntimeFailures() {
    return new Object[][] {
      {new AssertionError("write failed")}, {new IOException("write failed, thrown sneakily")}
    };
  }

  @Test(dataProvider = "nonRuntimeFailures")
  void ingestValidProposalsRejectsOnlyTheProposalWhoseSingleWriteThrowsANonRuntimeException(
      Throwable failure) throws Exception {
    // An Error, or a checked exception thrown sneakily, would otherwise escape to the caller, which
    // fails the whole group, including the proposal before it that is already written.
    MetadataChangeProposal adding = containerStatus("adding");
    MetadataChangeProposal before = containerStatus("before");
    MetadataChangeProposal failing = containerStatus("failing");
    MetadataChangeProposal after = containerStatus("after");
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenAnswer(
            invocation -> {
              List<MetadataChangeProposal> batch = proposalsOf(invocation.getArgument(1));
              if (batch.contains(adding)) {
                throw rejecting(adding);
              }
              if (batch.equals(List.of(failing))) {
                throw failure;
              }
              return List.of();
            });

    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient()
            .ingestValidProposals(opContext, List.of(adding, before, failing, after));

    assertEquals(rejected.stream().map(Pair::getFirst).toList(), List.of(adding, failing));
    Exception reported = rejected.get(1).getSecond();
    assertSame(failure instanceof Exception ? reported : reported.getCause(), failure);
    assertEquals(
        written.getAllValues().stream().map(JavaEntityClientTest::proposalsOf).toList(),
        List.of(
            List.of(adding, before, failing, after),
            List.of(before),
            List.of(failing),
            List.of(after)));
  }

  @Test
  void ingestValidProposalsRethrowsAVirtualMachineErrorAfterARejection() throws Exception {
    MetadataChangeProposal adding = containerStatus("adding");
    MetadataChangeProposal failing = containerStatus("failing");
    OutOfMemoryError failure = new OutOfMemoryError("out of memory");
    when(_entityService.ingestProposal(any(OperationContext.class), any(), eq(false)))
        .thenAnswer(
            invocation -> {
              List<MetadataChangeProposal> batch = proposalsOf(invocation.getArgument(1));
              if (batch.contains(adding)) {
                throw rejecting(adding);
              }
              throw failure;
            });

    OutOfMemoryError thrown =
        expectThrows(
            OutOfMemoryError.class,
            () -> getJavaEntityClient().ingestValidProposals(opContext, List.of(adding, failing)));
    assertSame(thrown, failure);
  }

  @Test
  void ingestValidProposalsDoesNotRewriteTimeseriesAspectsAfterARejection() throws Exception {
    MetadataChangeProposal profile =
        new MetadataChangeProposal()
            .setEntityUrn(
                UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,profiled,PROD)"))
            .setAspectName("datasetProfile")
            .setEntityType("dataset")
            .setChangeType(ChangeType.UPSERT)
            .setAspect(
                GenericRecordUtils.serializeAspect(new DatasetProfile().setTimestampMillis(1L)));
    MetadataChangeProposal adding = containerStatus("adding");
    when(_entityService.ingestProposal(any(OperationContext.class), any(), eq(false)))
        .thenThrow(rejecting(adding));

    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient().ingestValidProposals(opContext, List.of(profile, adding));

    assertEquals(rejected.stream().map(Pair::getFirst).toList(), List.of(adding));
    verify(_entityService, times(1))
        .ingestProposal(any(OperationContext.class), any(), anyBoolean());
  }

  @Test
  void ingestValidProposalsKeepsALaterProposalForTheSameAspect() throws Exception {
    MetadataChangeProposal adding = containerStatus("same");
    MetadataChangeProposal later =
        containerStatus("same")
            .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(true)));
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenThrow(rejecting(adding))
        .thenReturn(List.of());

    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient().ingestValidProposals(opContext, List.of(adding, later));

    assertEquals(rejected.stream().map(Pair::getFirst).toList(), List.of(adding));
    assertEquals(
        written.getAllValues().get(1).getMCPItems().stream()
            .map(item -> item.getMetadataChangeProposal())
            .toList(),
        List.of(later));
  }

  @Test
  void ingestValidProposalsKeepsAnEarlierProposalForTheSameAspect() throws Exception {
    // A valid proposal ahead of the one that adds the reference, for the same urn and aspect: only
    // the one the rejection names is rejected, and the valid one is written in the retry.
    MetadataChangeProposal earlier =
        containerStatus("same")
            .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(true)));
    MetadataChangeProposal adding = containerStatus("same");
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenThrow(rejecting(adding))
        .thenReturn(List.of());

    List<Pair<MetadataChangeProposal, Exception>> rejected =
        getJavaEntityClient().ingestValidProposals(opContext, List.of(earlier, adding));

    assertEquals(rejected.size(), 1);
    assertSame(rejected.get(0).getFirst(), adding);
    assertEquals(
        written.getAllValues().get(1).getMCPItems().stream()
            .map(item -> item.getMetadataChangeProposal())
            .toList(),
        List.of(earlier));
  }

  @Test
  void ingestValidProposalsRethrowsWhenADerivedWriteAddsTheReference() {
    // A side effect of the group wrote the urn and aspect one proposal also writes, and its write
    // added the reference: the group fails as a whole rather than rejecting that valid proposal.
    MetadataChangeProposal proposal = containerStatus("same");
    MetadataChangeProposal derived = containerStatus("same");
    UnknownReferenceAddedException rejection = rejecting(derived);
    when(_entityService.ingestProposal(any(OperationContext.class), any(), eq(false)))
        .thenThrow(rejection);

    UnknownReferenceAddedException thrown =
        expectThrows(
            UnknownReferenceAddedException.class,
            () -> getJavaEntityClient().ingestValidProposals(opContext, List.of(proposal)));

    assertSame(thrown, rejection);
    verify(_entityService, times(1))
        .ingestProposal(any(OperationContext.class), any(), anyBoolean());
  }

  @Test
  void ingestValidProposalsRethrowsAnUnknownReferenceNoProposalAdds() {
    MetadataChangeProposal proposal = containerStatus("proposal");
    UnknownReferenceAddedException rejection = rejecting(containerStatus("other"));
    when(_entityService.ingestProposal(any(OperationContext.class), any(), eq(false)))
        .thenThrow(rejection);

    UnknownReferenceAddedException thrown =
        expectThrows(
            UnknownReferenceAddedException.class,
            () -> getJavaEntityClient().ingestValidProposals(opContext, List.of(proposal)));

    assertSame(thrown, rejection);
  }

  @Test
  void ingestValidProposalsHonorsAttributedActorForSystemCaller() throws Exception {
    MetadataChangeProposal queued = containerStatus("queued");
    AttributedActorHeaders.stamp(queued, "urn:li:corpuser:alice");
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenReturn(List.of());

    getJavaEntityClient().ingestValidProposals(opContext, List.of(queued));

    AuditStamp stamp = written.getValue().getItems().iterator().next().getAuditStamp();
    assertEquals(stamp.getActor().toString(), "urn:li:corpuser:alice");
    assertEquals(
        stamp.getImpersonator().toString(),
        opContext.getSessionAuthentication().getActor().toUrnStr());
  }

  private static MetadataChangeProposal invalidOriginDatasetStatus() {
    return new MetadataChangeProposal()
        .setEntityUrn(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,t,not_a_fabric_type)"))
        .setAspectName("status")
        .setEntityType("dataset")
        .setChangeType(ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));
  }

  @Test
  void ingestProposalFailsWhenTheProposalIsRejected() {
    // GraphQL resolvers and the single-record MCE consumer call this; a dropped write must surface.
    assertThrows(
        IllegalArgumentException.class,
        () -> getJavaEntityClient().ingestProposal(opContext, invalidOriginDatasetStatus(), false));
    verify(_entityService, never())
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), anyBoolean());
  }

  @Test
  void batchIngestProposalsKeepsValidProposalsWhenOnlySomeAreRejected() throws Exception {
    // More than one batchIngestSize group, the first made only of rejected proposals.
    MetadataChangeProposal valid = containerStatus("valid");
    List<MetadataChangeProposal> proposals =
        List.of(
            invalidOriginDatasetStatus(),
            invalidOriginDatasetStatus(),
            invalidOriginDatasetStatus(),
            invalidOriginDatasetStatus(),
            invalidOriginDatasetStatus(),
            valid);
    ArgumentCaptor<AspectsBatch> written = ArgumentCaptor.forClass(AspectsBatch.class);
    when(_entityService.ingestProposal(any(OperationContext.class), written.capture(), eq(false)))
        .thenReturn(List.of());

    getJavaEntityClient().batchIngestProposals(opContext, proposals, false);

    assertEquals(
        written.getValue().getMCPItems().stream()
            .map(item -> item.getMetadataChangeProposal())
            .toList(),
        List.of(valid));
  }

  private static List<MetadataChangeProposal> proposalsOf(AspectsBatch batch) {
    return batch.getMCPItems().stream().map(item -> item.getMetadataChangeProposal()).toList();
  }

  private static UnknownReferenceAddedException rejecting(MetadataChangeProposal adding) {
    return new UnknownReferenceAddedException(
        "adds an unknown reference", adding.getEntityUrn(), adding.getAspectName(), adding);
  }
}
