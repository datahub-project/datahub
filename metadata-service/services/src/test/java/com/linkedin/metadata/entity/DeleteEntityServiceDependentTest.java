package com.linkedin.metadata.entity;

import static com.linkedin.metadata.search.utils.QueryUtils.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionStdOperator;
import com.linkedin.assertion.AssertionType;
import com.linkedin.assertion.CustomAssertionInfo;
import com.linkedin.assertion.DatasetAssertionInfo;
import com.linkedin.assertion.DatasetAssertionScope;
import com.linkedin.assertion.FieldAssertionInfo;
import com.linkedin.assertion.FreshnessAssertionInfo;
import com.linkedin.assertion.SchemaAssertionInfo;
import com.linkedin.assertion.SqlAssertionInfo;
import com.linkedin.assertion.VolumeAssertionInfo;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datacontract.DataContractProperties;
import com.linkedin.datacontract.DataQualityContract;
import com.linkedin.datacontract.DataQualityContractArray;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.service.AssertionService;
import com.linkedin.metadata.service.async.delete.PartialHardDeleteException;
import com.linkedin.metadata.service.async.delete.ReliableHardDelete;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.timeseries.DeleteAspectValuesResult;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.verification.VerificationMode;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * An assertion depends on the entity it asserts ({@code deleteWithDestination}): when that entity
 * is hard-deleted, the assertion is hard-deleted after it, instead of having the reference
 * stripped, which would leave an assertion of nothing. The real {@link HardDeleteService} and
 * {@link DeleteEntityService} run against entities faked in memory: deleting one removes it, so a
 * later read finds it gone. Graph edges only change when a test changes them, as the graph lags the
 * key delete.
 */
public class DeleteEntityServiceDependentTest {
  private static final Urn DATASET = UrnUtils.toDatasetUrn("hive", "db.asserted", "PROD");
  private static final Urn OTHER_DATASET = UrnUtils.toDatasetUrn("hive", "db.other", "PROD");
  private static final Urn DATA_JOB =
      UrnUtils.getUrn("urn:li:dataJob:(urn:li:dataFlow:(airflow,flow,PROD),job)");
  private static final Urn ASSERTION = UrnUtils.getUrn("urn:li:assertion:first");
  private static final Urn SECOND_ASSERTION = UrnUtils.getUrn("urn:li:assertion:second");
  private static final Urn FIELD_ONE = UrnUtils.getUrn("urn:li:schemaField:(" + DATASET + ",f1)");
  private static final Urn FIELD_TWO = UrnUtils.getUrn("urn:li:schemaField:(" + DATASET + ",f2)");
  private static final Urn TAG = UrnUtils.getUrn("urn:li:tag:unflagged");
  private static final Urn CONTRACT = UrnUtils.getUrn("urn:li:dataContract:asserted");
  private static final Urn KEPT_ASSERTION = UrnUtils.getUrn("urn:li:assertion:kept");
  private static final int GRAPH_LIMIT = 100;

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private EntityService<?> entityService;
  private GraphService graphService;
  private EntitySearchService searchService;
  private TimeseriesAspectService timeseriesAspectService;

  /** Entities with aspects (assertions), as read through the entity service. */
  private Map<Urn, EntityResponse> stored;

  /** Entities whose key row exists but whose aspects no test reads (the asserted entities). */
  private Set<Urn> live;

  /** Incoming graph edges, as the graph returns them. */
  private List<RelatedEntities> edges;

  @BeforeMethod
  public void setup() throws Exception {
    entityService = mock(EntityService.class);
    graphService = mock(GraphService.class);
    searchService = mock(EntitySearchService.class);
    timeseriesAspectService = mock(TimeseriesAspectService.class);
    stored = new HashMap<>();
    live = new HashSet<>(Set.of(DATASET, OTHER_DATASET, DATA_JOB));
    edges = new ArrayList<>();

    when(searchService.structuredScroll(
            any(OperationContext.class),
            anyList(),
            anyString(),
            any(Filter.class),
            isNull(),
            nullable(String.class),
            anyString(),
            anyInt()))
        .thenAnswer(invocation -> assertionsAsserting(invocation.getArgument(3)));
    when(searchService.filter(
            any(OperationContext.class),
            anyString(),
            any(Filter.class),
            isNull(),
            anyInt(),
            nullable(Integer.class)))
        .thenAnswer(
            invocation ->
                new SearchResult()
                    .setEntities(assertionsAsserting(invocation.getArgument(2)).getEntities()));
    when(entityService.exists(any(OperationContext.class), any(Urn.class), anyBoolean()))
        .thenAnswer(invocation -> exists(invocation.getArgument(1)));
    when(graphService.scrollRelatedEntities(
            any(),
            nullable(Set.class),
            any(),
            nullable(Set.class),
            any(),
            any(),
            any(),
            any(),
            nullable(String.class),
            any(),
            anyInt(),
            nullable(Long.class),
            nullable(Long.class)))
        .thenAnswer(
            invocation -> page(edgesTo(invocation.getArgument(2), invocation.getArgument(5))));
    when(entityService.getEntityV2(
            any(OperationContext.class), anyString(), any(Urn.class), anySet()))
        .thenAnswer(invocation -> stored.get(invocation.<Urn>getArgument(2)));
    when(entityService.captureDeleteCeiling(any(OperationContext.class), any(Urn.class)))
        .thenAnswer(
            invocation -> {
              final Urn urn = invocation.getArgument(1);
              return exists(urn) ? Optional.of(ceiling(urn)) : Optional.empty();
            });
    when(entityService.deleteUrn(
            any(OperationContext.class), any(Urn.class), any(DeleteCeiling.class)))
        .thenAnswer(invocation -> remove(invocation.getArgument(1)));
    when(entityService.ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean()))
        .thenAnswer(
            invocation ->
                IngestResult.builder()
                    .urn(invocation.<MetadataChangeProposal>getArgument(1).getEntityUrn())
                    .sqlCommitted(true)
                    .build());
    when(timeseriesAspectService.deleteAspectValues(any(), anyString(), anyString(), any()))
        .thenReturn(new DeleteAspectValuesResult().setNumDocsDeleted(0L));
  }

  // ---- every hard delete deletes the assertions of the entity after it

  @DataProvider
  public Object[][] entryPoints() {
    return new Object[][] {
      {"deleteEntity", (BiConsumer<HardDeleteService, Urn>) (s, u) -> s.deleteEntity(opContext, u)},
      {
        "deleteEntities",
        (BiConsumer<HardDeleteService, Urn>) (s, u) -> s.deleteEntities(opContext, List.of(u))
      },
      {
        "deleteEntityAndTimeseries",
        (BiConsumer<HardDeleteService, Urn>)
            (s, u) ->
                s.deleteEntityAndTimeseries(
                    opContext, opContext, u, List.of("datasetProfile"), null, null)
      },
      {
        "deleteReferencesThenEntity",
        (BiConsumer<HardDeleteService, Urn>)
            (s, u) -> s.deleteReferencesThenEntity(opContext, u, Supplier::get)
      }
    };
  }

  /**
   * The dataset's key goes first; then the assertion's timeseries values and its key, which takes
   * its assertionInfo with it. Catches: assertions deleted before (or without) the dataset, an
   * entry point that skips the pass, and run events left behind.
   */
  @Test(dataProvider = "entryPoints")
  public void aDatasetHardDeleteDeletesItsAssertionAfterTheDataset(
      final String entryPoint, final BiConsumer<HardDeleteService, Urn> delete) {
    assertion(ASSERTION, datasetAssertion(DATASET).setEntityUrn(DATASET));

    delete.accept(hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of()), DATASET);

    final InOrder inOrder = inOrder(entityService, timeseriesAspectService);
    inOrder.verify(entityService).deleteUrn(any(), eq(DATASET), any(DeleteCeiling.class));
    inOrder
        .verify(timeseriesAspectService)
        .deleteAspectValues(
            any(), eq(Constants.ASSERTION_ENTITY_NAME), eq("assertionRunEvent"), any());
    inOrder.verify(entityService).deleteUrn(any(), eq(ASSERTION), any(DeleteCeiling.class));
    assertFalse(stored.containsKey(ASSERTION));
    verifyNoAssertionInfoUpsert();
  }

  @DataProvider
  public Object[][] assertionTypes() {
    return new Object[][] {
      {DATASET, datasetAssertion(DATASET)},
      {
        DATASET,
        new AssertionInfo()
            .setType(AssertionType.FRESHNESS)
            .setFreshnessAssertion(new FreshnessAssertionInfo().setEntity(DATASET))
      },
      {
        DATASET,
        new AssertionInfo()
            .setType(AssertionType.VOLUME)
            .setVolumeAssertion(new VolumeAssertionInfo().setEntity(DATASET))
      },
      {
        DATASET,
        new AssertionInfo()
            .setType(AssertionType.SQL)
            .setSqlAssertion(new SqlAssertionInfo().setEntity(DATASET))
      },
      {
        DATASET,
        new AssertionInfo()
            .setType(AssertionType.FIELD)
            .setFieldAssertion(new FieldAssertionInfo().setEntity(DATASET))
      },
      {
        DATASET,
        new AssertionInfo()
            .setType(AssertionType.CUSTOM)
            .setCustomAssertion(new CustomAssertionInfo().setType("custom").setEntity(DATASET))
      },
      {
        DATASET,
        new AssertionInfo()
            .setType(AssertionType.DATA_SCHEMA)
            .setSchemaAssertion(new SchemaAssertionInfo().setEntity(DATASET))
      },
      {
        DATA_JOB,
        new AssertionInfo()
            .setType(AssertionType.FRESHNESS)
            .setFreshnessAssertion(new FreshnessAssertionInfo().setEntity(DATA_JOB))
      },
      {
        DATA_JOB,
        new AssertionInfo()
            .setType(AssertionType.DATA_SCHEMA)
            .setSchemaAssertion(new SchemaAssertionInfo().setEntity(DATA_JOB))
      }
    };
  }

  /** Catches a field left unflagged, or a check that knows only dataset assertions. */
  @Test(dataProvider = "assertionTypes")
  public void everyAssertionTypeIsDeletedWithItsTarget(
      final Urn target, final AssertionInfo assertion) {
    assertion(ASSERTION, assertion.setEntityUrn(target));

    hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of())
        .deleteEntity(opContext, target);

    verifyDeleted(ASSERTION);
  }

  /** Catches a decision read from {@code entityUrn} only, which older assertions lack. */
  @Test
  public void anAssertionWithoutEntityUrnIsDeleted() {
    assertion(ASSERTION, datasetAssertion(DATASET));

    hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of())
        .deleteEntity(opContext, DATASET);

    verifyDeleted(ASSERTION);
  }

  /**
   * An assertion that names the dataset but asserts another entity ({@code entityUrn}) belongs to
   * that entity: deleting the dataset neither deletes nor strips it, and nothing is refused.
   * Deleting the entity it asserts then deletes it. Catches deleting an assertion the caller may
   * not edit, through a field that names the deleted entity.
   */
  @Test
  public void anAssertionOfAnotherEntityIsDeletedOnlyWithThatEntity() {
    assertion(
        ASSERTION,
        new AssertionInfo()
            .setType(AssertionType.FRESHNESS)
            .setFreshnessAssertion(new FreshnessAssertionInfo().setEntity(OTHER_DATASET))
            .setDatasetAssertion(datasetAssertion(DATASET).getDatasetAssertion())
            .setEntityUrn(OTHER_DATASET));
    edges.add(asserts(ASSERTION, DATASET));
    final HardDeleteService hardDelete =
        hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of());

    hardDelete.deleteEntity(opContext, DATASET);

    verifyNotDeleted(ASSERTION);
    verifyNoAssertionInfoUpsert();

    hardDelete.deleteEntity(opContext, OTHER_DATASET);

    verifyDeleted(ASSERTION);
  }

  // ---- a failed pass fails the request; a retry finishes it

  /**
   * One assertion's delete is refused: the request fails (no success after a lost pass). The
   * dataset is already gone, so the retry skips its key and deletes the assertions the graph still
   * shows.
   */
  // Manual check: make HardDeleteService.deleteDependents catch and log the failure instead of
  // throwing; this test must fail. Revert.
  @Test
  public void aDependentFailureFailsTheDeleteAndARetryFinishesIt() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    assertion(SECOND_ASSERTION, datasetAssertion(DATASET));
    refuseFirstDeleteOf(ASSERTION);
    final HardDeleteService hardDelete =
        hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of());

    expectThrows(ValidationException.class, () -> hardDelete.deleteEntity(opContext, DATASET));

    assertFalse(live.contains(DATASET));
    assertTrue(stored.containsKey(SECOND_ASSERTION));

    hardDelete.deleteEntity(opContext, DATASET);

    verify(entityService, times(1)).deleteUrn(any(), eq(DATASET), any(DeleteCeiling.class));
    assertFalse(stored.containsKey(ASSERTION));
    assertFalse(stored.containsKey(SECOND_ASSERTION));
  }

  /**
   * The key delete drops the dataset's graph edges, so a retry finds its assertions from their own
   * side, the assertion index, and deletes them, with no cleanup's list. Catches a retry that reads
   * the graph alone and leaves the assertions of a gone entity behind for good.
   */
  @Test
  public void aRetryAfterTheEdgesAreGoneFindsTheAssertionsFromTheirIndex() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    assertion(SECOND_ASSERTION, datasetAssertion(DATASET));
    refuseFirstDeleteOf(ASSERTION);
    final HardDeleteService hardDelete =
        hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of());
    expectThrows(ValidationException.class, () -> hardDelete.deleteEntity(opContext, DATASET));
    edges.clear();

    hardDelete.deleteEntity(opContext, DATASET);

    assertFalse(stored.containsKey(ASSERTION));
    assertFalse(stored.containsKey(SECOND_ASSERTION));
  }

  /**
   * A gone dataset's index read is bounded as the graph read is: one page of one more than the
   * limit, then SKIP leaves them. Catches an unbounded index scroll on every retry, and a bounded
   * read that stops a scroll early and leaves it open: it is a plain search, with no scroll.
   */
  @Test
  public void aGoneTargetsIndexReadStopsOnceItIsOverTheLimit() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    assertion(SECOND_ASSERTION, datasetAssertion(DATASET));
    edges.clear();
    live.remove(DATASET);

    hardDelete(limited(1), GraphReferenceOverLimit.SKIP, List.of())
        .deleteEntity(opContext, DATASET);

    verifyNotDeleted(ASSERTION);
    verifyNotDeleted(SECOND_ASSERTION);
    verify(searchService)
        .filter(
            any(OperationContext.class),
            eq(Constants.ASSERTION_ENTITY_NAME),
            any(Filter.class),
            isNull(),
            eq(0),
            eq(2));
    verify(searchService, never())
        .structuredScroll(
            any(OperationContext.class),
            anyList(),
            anyString(),
            any(Filter.class),
            isNull(),
            nullable(String.class),
            anyString(),
            anyInt());
  }

  @DataProvider
  public Object[][] indexReads() {
    return new Object[][] {
      // A request reads one more than its limit: one plain search.
      {100, false},
      // No limit reads every page, as a caller that deletes them all does: a scroll.
      {Integer.MAX_VALUE, true}
    };
  }

  /**
   * Index lag: the dataset and its graph edges are gone, and the assertion's search document is not
   * written yet. A retry finds nothing, leaves the assertion and does not fail, whether it reads
   * the index with one search (a request) or a scroll (no limit). Catches a retry that fails when
   * it finds no dependent of a gone target, so it is retried for good.
   */
  @Test(dataProvider = "indexReads")
  public void aRetryBeforeTheAssertionIsIndexedLeavesItAndSucceeds(
      final int dependentDeleteLimit, final boolean scrolls) {
    assertion(ASSERTION, datasetAssertion(DATASET));
    edges.clear();
    live.remove(DATASET);
    doReturn(new SearchResult().setEntities(new SearchEntityArray()))
        .when(searchService)
        .filter(
            any(OperationContext.class),
            anyString(),
            any(Filter.class),
            isNull(),
            anyInt(),
            nullable(Integer.class));
    doReturn(new ScrollResult().setEntities(new SearchEntityArray()).setNumEntities(0))
        .when(searchService)
        .structuredScroll(
            any(OperationContext.class),
            anyList(),
            anyString(),
            any(Filter.class),
            isNull(),
            nullable(String.class),
            anyString(),
            anyInt());

    hardDelete(limited(dependentDeleteLimit), GraphReferenceOverLimit.SKIP, List.of())
        .deleteEntity(opContext, DATASET);

    // Left for the assertion-entity-not-found consistency check (or a reprocess run) to delete.
    assertTrue(stored.containsKey(ASSERTION));
    verifyNotDeleted(ASSERTION);
    verify(searchService, times(scrolls ? 0 : 1))
        .filter(
            any(OperationContext.class),
            eq(Constants.ASSERTION_ENTITY_NAME),
            any(Filter.class),
            isNull(),
            eq(0),
            anyInt());
    verify(searchService, times(scrolls ? 1 : 0))
        .structuredScroll(
            any(OperationContext.class),
            eq(List.of(Constants.ASSERTION_ENTITY_NAME)),
            anyString(),
            any(Filter.class),
            isNull(),
            nullable(String.class),
            anyString(),
            anyInt());
  }

  /** Catches an index read on every delete: a dataset that exists has its edges. */
  @Test
  public void aLiveTargetIsNotLookedUpInTheIndex() {
    assertion(ASSERTION, datasetAssertion(DATASET));

    hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of())
        .deleteEntity(opContext, DATASET);

    verifyDeleted(ASSERTION);
    // Only the assertion index lookup; the references pass of each dependent still scrolls search.
    verify(searchService, never())
        .filter(
            any(OperationContext.class),
            eq(Constants.ASSERTION_ENTITY_NAME),
            any(Filter.class),
            isNull(),
            anyInt(),
            nullable(Integer.class));
    verify(searchService, never())
        .structuredScroll(
            any(OperationContext.class),
            eq(List.of(Constants.ASSERTION_ENTITY_NAME)),
            anyString(),
            any(Filter.class),
            isNull(),
            nullable(String.class),
            anyString(),
            anyInt());
  }

  /** Known dependents from a cleanup: one that still knows them lets the retry finish. */
  @Test
  public void aRetryAfterTheEdgesAreGoneDeletesWhatACleanupStillKnows() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    assertion(SECOND_ASSERTION, datasetAssertion(DATASET));
    refuseFirstDeleteOf(ASSERTION);
    final DependentEntityCleanup cleanup = mock(DependentEntityCleanup.class);
    when(cleanup.knownDependents(any(), eq(DATASET)))
        .thenReturn(List.of(ASSERTION, SECOND_ASSERTION));
    final HardDeleteService hardDelete =
        hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of(cleanup));
    expectThrows(ValidationException.class, () -> hardDelete.deleteEntity(opContext, DATASET));
    edges.clear();

    hardDelete.deleteEntity(opContext, DATASET);

    assertFalse(stored.containsKey(ASSERTION));
    assertFalse(stored.containsKey(SECOND_ASSERTION));
  }

  /** Catches a hook that runs after the delete, when there is nothing left for it to find. */
  @Test
  public void beforeDeleteRunsBeforeEachDependentIsDeleted() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    final DependentEntityCleanup cleanup = mock(DependentEntityCleanup.class);
    when(cleanup.knownDependents(any(), any())).thenReturn(List.of());

    hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of(cleanup))
        .deleteEntity(opContext, DATASET);

    final InOrder inOrder = inOrder(cleanup, entityService);
    inOrder.verify(entityService).deleteUrn(any(), eq(DATASET), any(DeleteCeiling.class));
    inOrder.verify(cleanup).beforeDelete(any(), eq(ASSERTION), eq(DATASET));
    inOrder.verify(entityService).deleteUrn(any(), eq(ASSERTION), any(DeleteCeiling.class));
  }

  /** Another delete got there first: nothing to do, and the request succeeds. */
  @Test
  public void aDependentAlreadyDeletedIsASuccess() {
    edges.add(asserts(ASSERTION, DATASET));

    hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of())
        .deleteEntity(opContext, DATASET);

    assertFalse(live.contains(DATASET));
    verifyNotDeleted(ASSERTION);
  }

  /** Written to since its versions were read: it stays, and the request says so. */
  @Test
  public void aDependentWrittenSinceFailsTheDelete() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    doReturn(deleteResult(ASSERTION, false))
        .when(entityService)
        .deleteUrn(any(), eq(ASSERTION), any(DeleteCeiling.class));

    expectThrows(
        PartialHardDeleteException.class,
        () ->
            hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of())
                .deleteEntity(opContext, DATASET));
  }

  /**
   * The dataset is re-created under the same urn (as ingestion does, with its assertions) while its
   * assertions are being deleted: the pass stops before the next one, which now belongs to the new
   * dataset, and the delete does not fail. Catches a target checked once per pass.
   */
  @Test
  public void aTargetReCreatedDuringThePassStopsItWithoutFailing() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    assertion(SECOND_ASSERTION, datasetAssertion(DATASET));
    doAnswer(
            invocation -> {
              final RollbackRunResult result = remove(ASSERTION);
              live.add(DATASET);
              return result;
            })
        .when(entityService)
        .deleteUrn(any(), eq(ASSERTION), any(DeleteCeiling.class));

    hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of())
        .deleteEntity(opContext, DATASET);

    verifyDeleted(ASSERTION);
    verifyNotDeleted(SECOND_ASSERTION);
    assertTrue(stored.containsKey(SECOND_ASSERTION));
  }

  /**
   * Deleting a dependent removes the references other entities hold to it, as any hard delete with
   * its references does: a data contract that includes the assertion no longer names it, and keeps
   * the assertion it still has. Catches a dependent deleted by key only, leaving the contract
   * pointing at nothing.
   */
  @Test
  public void aDependentDeleteRemovesTheReferencesToIt() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    stored.put(
        CONTRACT,
        response(
            CONTRACT,
            Constants.DATA_CONTRACT_PROPERTIES_ASPECT_NAME,
            new DataContractProperties()
                .setEntity(DATASET)
                .setDataQuality(
                    new DataQualityContractArray(
                        new DataQualityContract().setAssertion(ASSERTION),
                        new DataQualityContract().setAssertion(KEPT_ASSERTION)))));
    edges.add(
        new RelatedEntities(
            "IncludesDataQualityAssertion",
            CONTRACT.toString(),
            ASSERTION.toString(),
            RelationshipDirection.INCOMING,
            null));

    hardDelete(service(true), GraphReferenceOverLimit.SKIP, List.of())
        .deleteEntity(opContext, DATASET);

    verifyDeleted(ASSERTION);
    final DataContractProperties written =
        writtenAspect(
            CONTRACT, Constants.DATA_CONTRACT_PROPERTIES_ASPECT_NAME, DataContractProperties.class);
    assertEquals(
        written.getDataQuality().stream().map(DataQualityContract::getAssertion).toList(),
        List.of(KEPT_ASSERTION));
    verifyNotDeleted(CONTRACT);
  }

  // ---- switch and limit

  /** Nothing dependent is read or deleted, and the reference is stripped as before the change. */
  // Manual check: make HardDeleteService.dependentCandidates ignore isDeleteDependentsEnabled and
  // DeleteEntityService.namesAsDependent ignore the switch; this test must fail. Revert.
  @Test
  public void withTheSwitchOffReferencesAreHandledAsBefore() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    final DependentEntityCleanup cleanup = mock(DependentEntityCleanup.class);

    hardDelete(service(false), GraphReferenceOverLimit.SKIP, List.of(cleanup))
        .deleteReferencesThenEntity(opContext, DATASET, Supplier::get);

    verifyNoInteractions(cleanup);
    verifyAssertsScrolls(never());
    verifyNotDeleted(ASSERTION);
    verifyAssertionInfoStripped();
  }

  /**
   * The switch off, every hard delete is the one before the change: no dependent is looked for (no
   * graph read of the flagged relationship, no cleanup asked) or deleted. Catches an entry point
   * that reads or deletes dependents without asking the switch.
   */
  @Test(dataProvider = "entryPoints")
  public void withTheSwitchOffNoDeleteLooksForOrDeletesADependent(
      final String entryPoint, final BiConsumer<HardDeleteService, Urn> delete) {
    assertion(ASSERTION, datasetAssertion(DATASET));
    final DependentEntityCleanup cleanup = mock(DependentEntityCleanup.class);

    delete.accept(
        hardDelete(service(false), GraphReferenceOverLimit.SKIP, List.of(cleanup)), DATASET);

    assertFalse(live.contains(DATASET));
    verifyNoInteractions(cleanup);
    verifyAssertsScrolls(never());
    verifyNotDeleted(ASSERTION);
    assertTrue(stored.containsKey(ASSERTION));
  }

  /**
   * The switch off, the references of an entity that is already gone are removed as before: the
   * assertion has its reference stripped and is not deleted, and nothing looks for dependents.
   */
  @Test
  public void withTheSwitchOffTheReferencesOfAGoneEntityAreRemovedAsBefore() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    live.remove(DATASET);
    final DependentEntityCleanup cleanup = mock(DependentEntityCleanup.class);

    hardDelete(service(false), GraphReferenceOverLimit.SKIP, List.of(cleanup))
        .deleteReferencesThenEntity(opContext, DATASET, Supplier::get)
        .run();

    verifyNoInteractions(cleanup);
    verifyAssertsScrolls(never());
    verifyNotDeleted(ASSERTION);
    verify(entityService, never()).deleteUrn(any(), eq(DATASET), any(DeleteCeiling.class));
    verifyAssertionInfoStripped();
  }

  /** Over the in-request limit with SKIP: the dataset goes, its assertions stay and are counted. */
  @Test
  public void overTheLimitWithSkipDeletesTheTargetAndNoDependent() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    assertion(SECOND_ASSERTION, datasetAssertion(DATASET));
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    hardDelete(limited(1), GraphReferenceOverLimit.SKIP, List.of())
        .deleteEntity(contextWith(registry), DATASET);

    assertFalse(live.contains(DATASET));
    verifyNotDeleted(ASSERTION);
    verifyNotDeleted(SECOND_ASSERTION);
    assertEquals(
        registry
            .counter(HardDeleteService.DEPENDENTS_SKIPPED_METRIC, "reason", "over_limit")
            .count(),
        1.0);
  }

  /** Over the limit with REFUSE: refused before anything, the dataset included, is deleted. */
  @Test
  public void overTheLimitWithRefuseDeletesNothing() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    assertion(SECOND_ASSERTION, datasetAssertion(DATASET));

    expectThrows(
        GraphReferenceLimitExceededException.class,
        () ->
            hardDelete(limited(1), GraphReferenceOverLimit.REFUSE, List.of())
                .deleteReferencesThenEntity(opContext, DATASET, Supplier::get));

    assertTrue(live.contains(DATASET));
    verify(entityService, never()).deleteUrn(any(), any(Urn.class), any(DeleteCeiling.class));
    verifyNoAssertionInfoUpsert();
  }

  @DataProvider
  public Object[][] oneOverTheLimit() {
    return new Object[][] {
      // The graph alone gives one more than the limit: no cleanup is asked.
      {false},
      // The graph gives exactly the limit, and a cleanup knows one more.
      {true}
    };
  }

  /**
   * Limit 1 and exactly 2 dependents, with SKIP: the dataset goes and neither assertion does.
   * Catches an off-by-one in when the graph is enough to stop: with the graph at exactly the limit
   * the cleanups are still asked, and the one they know puts the delete over.
   */
  @Test(dataProvider = "oneOverTheLimit")
  public void exactlyOneOverTheLimitWithSkipDeletesNoDependent(final boolean cleanupKnowsOneMore) {
    final DependentEntityCleanup cleanup = twoDependents(cleanupKnowsOneMore);

    hardDelete(limited(1), GraphReferenceOverLimit.SKIP, List.of(cleanup))
        .deleteEntity(opContext, DATASET);

    assertFalse(live.contains(DATASET));
    verifyNotDeleted(ASSERTION);
    verifyNotDeleted(SECOND_ASSERTION);
    verify(cleanup, times(cleanupKnowsOneMore ? 1 : 0)).knownDependents(any(), eq(DATASET));
  }

  /** As above with REFUSE: refused before anything, the dataset included, is deleted. */
  @Test(dataProvider = "oneOverTheLimit")
  public void exactlyOneOverTheLimitWithRefuseDeletesNothing(final boolean cleanupKnowsOneMore) {
    final DependentEntityCleanup cleanup = twoDependents(cleanupKnowsOneMore);

    expectThrows(
        GraphReferenceLimitExceededException.class,
        () ->
            hardDelete(limited(1), GraphReferenceOverLimit.REFUSE, List.of(cleanup))
                .deleteEntity(opContext, DATASET));

    assertTrue(live.contains(DATASET));
    verify(entityService, never()).deleteUrn(any(), any(Urn.class), any(DeleteCeiling.class));
  }

  /**
   * Limit 1 and exactly 1 dependent, which the graph and a cleanup both name: under the limit, so
   * even REFUSE deletes it. Catches a limit counted with {@code <} or a dependent counted twice.
   */
  @Test
  public void exactlyTheLimitIsDeleted() {
    assertion(ASSERTION, datasetAssertion(DATASET));
    final DependentEntityCleanup cleanup = mock(DependentEntityCleanup.class);
    when(cleanup.knownDependents(any(), eq(DATASET))).thenReturn(List.of(ASSERTION));

    hardDelete(limited(1), GraphReferenceOverLimit.REFUSE, List.of(cleanup))
        .deleteEntity(opContext, DATASET);

    assertFalse(live.contains(DATASET));
    verifyDeleted(ASSERTION);
    verify(cleanup).knownDependents(any(), eq(DATASET));
  }

  /**
   * Many pages of assertions, more than the limit: a request only needs to know it is over, so it
   * stops reading once it has found one more than the limit (one page here) and closes the scroll.
   * Catches every edge being scrolled before the limit is applied, and every list a cleanup knows
   * of being read after the limit is already passed.
   */
  @Test
  public void aRequestStopsReadingTheGraphOnceItIsOverTheLimit() {
    assertsPages(5, 2);
    final DependentEntityCleanup cleanup = mock(DependentEntityCleanup.class);

    hardDelete(limited(1), GraphReferenceOverLimit.SKIP, List.of(cleanup))
        .deleteEntity(opContext, DATASET);

    assertFalse(live.contains(DATASET));
    verifyAssertsScrolls(times(1));
    // A page of one more than the limit, not a full batch of 1000.
    verify(graphService)
        .scrollRelatedEntities(
            any(),
            nullable(Set.class),
            any(),
            nullable(Set.class),
            any(),
            eq(Set.of("Asserts")),
            any(),
            any(),
            nullable(String.class),
            any(),
            eq(2),
            nullable(Long.class),
            nullable(Long.class));
    verify(graphService).closeRelatedEntitiesScroll(any(), eq("1"));
    verifyNoInteractions(searchService);
    // Over the limit already, so SKIP reads no cleanup's list either.
    verify(cleanup, never()).knownDependents(any(), any());
  }

  /** Asked for all of them (the job, which has no limit), every page is read. */
  @Test
  public void findDependentsReadsEveryPageWhenAskedForAll() {
    assertsPages(5, 2);

    assertEquals(service(true).findDependents(opContext, DATASET, Integer.MAX_VALUE).size(), 10);

    verifyAssertsScrolls(times(5));
    verify(graphService, never()).closeRelatedEntitiesScroll(any(), any());
  }

  // ---- reference passes never strip or delete a dependent

  /** A references pass, live dataset or gone: its assertions are neither stripped nor deleted. */
  @Test
  public void aReferencesPassLeavesDependentsAlone() {
    assertion(ASSERTION, datasetAssertion(DATASET));

    service(true).deleteReferencesTo(opContext, DATASET, false);
    live.remove(DATASET);
    service(true)
        .deleteReferencesTo(opContext, DATASET, false, List.of(asserts(ASSERTION, DATASET)));

    verifyNotDeleted(ASSERTION);
    verifyNoAssertionInfoUpsert();
  }

  /** Only the asserted entity is flagged: a column the assertion also names is just removed. */
  @Test
  public void aSchemaFieldDeleteStripsTheFieldAndKeepsTheAssertion() {
    assertion(
        ASSERTION,
        new AssertionInfo()
            .setType(AssertionType.DATASET)
            .setDatasetAssertion(
                new DatasetAssertionInfo()
                    .setDataset(DATASET)
                    .setScope(DatasetAssertionScope.DATASET_COLUMN)
                    .setFields(new UrnArray(FIELD_ONE, FIELD_TWO))
                    .setOperator(AssertionStdOperator.NOT_NULL)));
    edges.add(asserts(ASSERTION, FIELD_ONE));

    service(true).deleteReferencesTo(opContext, FIELD_ONE, false);

    final AssertionInfo written =
        writtenAspect(ASSERTION, Constants.ASSERTION_INFO_ASPECT_NAME, AssertionInfo.class);
    assertEquals(written.getDatasetAssertion().getFields(), new UrnArray(FIELD_TWO));
    verifyNotDeleted(ASSERTION);
  }

  // ---- discovery

  @Test
  public void dependentRelationshipNamesAreTheFlaggedOnesPointingAtTheType() {
    final DeleteEntityService service = service(true);

    assertEquals(
        service.dependentRelationshipNames(opContext, DATASET.getEntityType()), Set.of("Asserts"));
    assertTrue(service.dependentRelationshipNames(opContext, TAG.getEntityType()).isEmpty());
  }

  /** Catches a graph read on every delete: a tag has no flagged relationship pointing at it. */
  @Test
  public void findDependentsReadsNothingForOtherTypes() {
    final DeleteEntityService service = service(true);

    assertTrue(service.findDependents(opContext, TAG, Integer.MAX_VALUE).isEmpty());
    verifyNoInteractions(graphService);
  }

  // ---- helpers

  private DeleteEntityService service(final boolean deleteDependents) {
    return DeleteEntityService.builder()
        .entityService(entityService)
        .graphService(graphService)
        .searchService(searchService)
        .metricUtils(mock(MetricUtils.class))
        .conditionalReferenceWrites(true)
        .formReferenceRejections(mock(FormReferenceRejections.class))
        .deleteDependentsEnabled(deleteDependents)
        .build();
  }

  private DeleteEntityService limited(final int dependentDeleteLimit) {
    return DeleteEntityService.builder()
        .entityService(entityService)
        .graphService(graphService)
        .searchService(searchService)
        .conditionalReferenceWrites(true)
        .formReferenceRejections(mock(FormReferenceRejections.class))
        .dependentDeleteLimit(dependentDeleteLimit)
        .build();
  }

  private HardDeleteService hardDelete(
      final DeleteEntityService deleteEntityService,
      final GraphReferenceOverLimit overLimit,
      final List<DependentEntityCleanup> cleanups) {
    return new HardDeleteService(
        entityService,
        deleteEntityService,
        timeseriesAspectService,
        new ReliableHardDelete(entityService, true),
        null,
        GRAPH_LIMIT,
        overLimit,
        () -> cleanups);
  }

  private static AssertionInfo datasetAssertion(final Urn dataset) {
    return new AssertionInfo()
        .setType(AssertionType.DATASET)
        .setDatasetAssertion(
            new DatasetAssertionInfo()
                .setDataset(dataset)
                .setScope(DatasetAssertionScope.DATASET_ROWS)
                .setOperator(AssertionStdOperator.GREATER_THAN));
  }

  /** Stores the assertion and the graph edge to the entity it asserts ({@code entityUrn}). */
  private void assertion(final Urn urn, final AssertionInfo assertion) {
    stored.put(urn, response(urn, Constants.ASSERTION_INFO_ASPECT_NAME, assertion));
    edges.add(asserts(urn, AssertionService.getAsserteeUrn(assertion)));
  }

  /**
   * Two assertions of the dataset. The graph holds both, or only the first when {@code
   * cleanupKnowsTheSecond}, and the returned cleanup knows the second.
   */
  private DependentEntityCleanup twoDependents(final boolean cleanupKnowsTheSecond) {
    assertion(ASSERTION, datasetAssertion(DATASET));
    final DependentEntityCleanup cleanup = mock(DependentEntityCleanup.class);
    if (cleanupKnowsTheSecond) {
      stored.put(
          SECOND_ASSERTION,
          response(
              SECOND_ASSERTION, Constants.ASSERTION_INFO_ASPECT_NAME, datasetAssertion(DATASET)));
      when(cleanup.knownDependents(any(), eq(DATASET))).thenReturn(List.of(SECOND_ASSERTION));
    } else {
      assertion(SECOND_ASSERTION, datasetAssertion(DATASET));
    }
    return cleanup;
  }

  /**
   * The assertion index: the stored assertions whose asserted entity is the one {@code filter}
   * names. {@code AssertionInfoMutator} writes {@code entityUrn} on every write, so it is the
   * assertee.
   */
  private ScrollResult assertionsAsserting(final Filter filter) {
    final SearchEntityArray hits = new SearchEntityArray();
    stored.forEach(
        (urn, response) -> {
          if (!Constants.ASSERTION_ENTITY_NAME.equals(urn.getEntityType())) {
            return;
          }
          final AssertionInfo info =
              new AssertionInfo(
                  response
                      .getAspects()
                      .get(Constants.ASSERTION_INFO_ASPECT_NAME)
                      .getValue()
                      .data());
          if (newFilter("entity", AssertionService.getAsserteeUrn(info).toString())
              .equals(filter)) {
            hits.add(new SearchEntity().setEntity(urn));
          }
        });
    final ScrollResult result = new ScrollResult();
    result.setEntities(hits);
    result.setNumEntities(hits.size());
    return result;
  }

  private boolean exists(final Urn urn) {
    return live.contains(urn) || stored.containsKey(urn);
  }

  private RollbackRunResult remove(final Urn urn) {
    final boolean existed = exists(urn);
    live.remove(urn);
    stored.remove(urn);
    return deleteResult(urn, existed);
  }

  /** The first delete of {@code urn} is refused by a validator; a later one goes through. */
  private void refuseFirstDeleteOf(final Urn urn) {
    final boolean[] refused = {false};
    doAnswer(
            invocation -> {
              if (!refused[0]) {
                refused[0] = true;
                throw new ValidationException("refused");
              }
              return remove(urn);
            })
        .when(entityService)
        .deleteUrn(any(), eq(urn), any(DeleteCeiling.class));
  }

  private List<RelatedEntities> edgesTo(final Filter destination, final Set<String> types) {
    return edges.stream()
        .filter(edge -> newFilter("urn", edge.getDestinationUrn()).equals(destination))
        .filter(edge -> types.isEmpty() || types.contains(edge.getRelationshipType()))
        .toList();
  }

  private static EntityResponse response(
      final Urn urn, final String aspectName, final RecordTemplate aspect) {
    final EnvelopedAspect envelopedAspect =
        new EnvelopedAspect()
            .setName(aspectName)
            .setValue(new Aspect(aspect.data()))
            .setVersion(0L)
            .setSystemMetadata(new SystemMetadata().setVersion("1"));
    final EntityResponse response = new EntityResponse();
    response.setUrn(urn);
    response.setEntityName(urn.getEntityType());
    response.setAspects(new EnvelopedAspectMap(Map.of(aspectName, envelopedAspect)));
    return response;
  }

  private static DeleteCeiling ceiling(final Urn urn) {
    return new DeleteCeiling(Map.of(urn.getEntityType() + "Key", 1L), 1L);
  }

  /** {@code keyDeleted} false: only the captured aspects were deleted, and the key is left. */
  private static RollbackRunResult deleteResult(final Urn urn, final boolean keyDeleted) {
    return new RollbackRunResult(
        List.of(),
        keyDeleted ? 1 : 0,
        List.of(
            new RollbackResult(
                urn,
                urn.getEntityType(),
                urn.getEntityType() + "Key",
                null,
                null,
                null,
                null,
                ChangeType.DELETE,
                keyDeleted,
                0)));
  }

  private static RelatedEntities asserts(final Urn assertion, final Urn target) {
    return new RelatedEntities(
        "Asserts", assertion.toString(), target.toString(), RelationshipDirection.INCOMING, null);
  }

  private static RelatedEntitiesScrollResult page(final List<RelatedEntities> referrers) {
    return RelatedEntitiesScrollResult.builder()
        .numResults(referrers.size())
        .pageSize(referrers.size())
        .scrollId(null)
        .entities(List.copyOf(referrers))
        .build();
  }

  /**
   * {@code pages} pages of {@code perPage} assertion urns holding {@code Asserts} to the dataset,
   * scroll ids "1", "2", ...; the assertions themselves are not stored.
   */
  private void assertsPages(final int pages, final int perPage) {
    doAnswer(
            invocation -> {
              final String scrollId = invocation.getArgument(8);
              final int page = scrollId == null ? 0 : Integer.parseInt(scrollId);
              final List<RelatedEntities> referrers = new ArrayList<>();
              for (int i = 0; i < perPage; i++) {
                referrers.add(
                    asserts(UrnUtils.getUrn("urn:li:assertion:p" + page + "-" + i), DATASET));
              }
              return RelatedEntitiesScrollResult.builder()
                  .numResults(pages * perPage)
                  .pageSize(perPage)
                  .scrollId(page + 1 < pages ? String.valueOf(page + 1) : null)
                  .entities(referrers)
                  .build();
            })
        .when(graphService)
        .scrollRelatedEntities(
            any(),
            nullable(Set.class),
            any(),
            nullable(Set.class),
            any(),
            eq(Set.of("Asserts")),
            any(),
            any(),
            nullable(String.class),
            any(),
            anyInt(),
            nullable(Long.class),
            nullable(Long.class));
  }

  /** The graph reads that look for dependents: only those filter on the flagged relationship. */
  private void verifyAssertsScrolls(final VerificationMode mode) {
    verify(graphService, mode)
        .scrollRelatedEntities(
            any(),
            nullable(Set.class),
            any(),
            nullable(Set.class),
            any(),
            eq(Set.of("Asserts")),
            any(),
            any(),
            nullable(String.class),
            any(),
            anyInt(),
            nullable(Long.class),
            nullable(Long.class));
  }

  /** The assertion's reference was stripped, as a reference pass did before the change. */
  private void verifyAssertionInfoStripped() {
    verify(entityService, atLeastOnce())
        .ingestProposal(
            any(OperationContext.class),
            argThat(
                proposal ->
                    proposal.getChangeType() == ChangeType.UPSERT
                        && Constants.ASSERTION_INFO_ASPECT_NAME.equals(proposal.getAspectName())),
            any(AuditStamp.class),
            anyBoolean());
  }

  private void verifyDeleted(final Urn urn) {
    verify(entityService).deleteUrn(any(OperationContext.class), eq(urn), any(DeleteCeiling.class));
  }

  private void verifyNotDeleted(final Urn urn) {
    verify(entityService, never())
        .deleteUrn(any(OperationContext.class), eq(urn), any(DeleteCeiling.class));
    verify(entityService, never()).deleteUrn(any(OperationContext.class), eq(urn));
  }

  private void verifyNoAssertionInfoUpsert() {
    verify(entityService, never())
        .ingestProposal(
            any(OperationContext.class),
            argThat(
                proposal ->
                    proposal.getChangeType() == ChangeType.UPSERT
                        && Constants.ASSERTION_INFO_ASPECT_NAME.equals(proposal.getAspectName())),
            any(AuditStamp.class),
            anyBoolean());
  }

  /** The one upsert of {@code aspectName} on {@code urn}, as written. */
  private <T extends RecordTemplate> T writtenAspect(
      final Urn urn, final String aspectName, final Class<T> aspectClass) {
    final ArgumentCaptor<MetadataChangeProposal> proposals =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    verify(entityService, atLeastOnce())
        .ingestProposal(
            any(OperationContext.class), proposals.capture(), any(AuditStamp.class), anyBoolean());
    final List<MetadataChangeProposal> matching =
        proposals.getAllValues().stream()
            .filter(
                proposal ->
                    proposal.getEntityUrn().equals(urn)
                        && aspectName.equals(proposal.getAspectName())
                        && proposal.getChangeType() == ChangeType.UPSERT)
            .toList();
    assertEquals(matching.size(), 1);
    return GenericRecordUtils.deserializeAspect(
        matching.get(0).getAspect().getValue(),
        matching.get(0).getAspect().getContentType(),
        aspectClass);
  }

  private static OperationContext contextWith(final SimpleMeterRegistry registry) {
    final MetricUtils metricUtils = MetricUtils.builder().registry(registry).build();
    return TestOperationContexts.systemContextTraceNoSearchAuthorization(
        null,
        () ->
            SystemTelemetryContext.builder()
                .metricUtils(metricUtils)
                .tracer(OpenTelemetry.noop().getTracer("test"))
                .build());
  }
}
