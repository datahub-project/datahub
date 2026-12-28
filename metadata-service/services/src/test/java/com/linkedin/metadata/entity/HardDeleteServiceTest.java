package com.linkedin.metadata.entity;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.util.exception.ModelConversionException;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.models.graph.RelatedEntity;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.run.DeleteEntityResponse;
import com.linkedin.metadata.run.DeleteReferencesResponse;
import com.linkedin.metadata.run.RelatedAspectArray;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.service.DeleteKind;
import com.linkedin.metadata.service.HardDeleteDispatcher;
import com.linkedin.metadata.service.HardDeleteRequest;
import com.linkedin.metadata.service.VersionSetArgs;
import com.linkedin.metadata.service.async.delete.ReliableHardDelete;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.timeseries.DeleteAspectValuesResult;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.mockito.InOrder;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Each delete: no dispatcher runs today's code; taken runs nothing here; declined runs today's code
 * after one offer; the {@code reliableHardDelete} flag never decides the offer. The overloads that
 * take versions never offer, and the flag picks bounded or unbounded.
 */
public class HardDeleteServiceTest {
  private static final Urn URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)");
  private static final Urn OTHER =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.other,PROD)");
  private static final DeleteCeiling CAPTURED =
      new DeleteCeiling(Map.of("datasetKey", 1L, "datasetProperties", 3L), 7L);
  private static final int LIMIT = 100;
  private static final List<String> ASPECTS = List.of("datasetProfile");
  private static final List<String> TWO_ASPECTS = List.of("datasetProfile", "operation");
  private static final long START = 10L;
  private static final long END = 20L;

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private EntityService<?> entityService;
  private DeleteEntityService deleteEntityService;
  private TimeseriesAspectService timeseriesAspectService;
  private HardDeleteDispatcher dispatcher;
  private DeleteReferencesResponse referencesDeleted;

  @BeforeMethod
  @SuppressWarnings("unchecked")
  public void setup() {
    entityService = mock(EntityService.class);
    deleteEntityService = mock(DeleteEntityService.class);
    timeseriesAspectService = mock(TimeseriesAspectService.class);
    dispatcher = mock(HardDeleteDispatcher.class);
    // offer() reads dispatch(), as the interface's default does, unless a test says otherwise.
    when(dispatcher.offer(any(), any())).thenCallRealMethod();
    referencesDeleted =
        new DeleteReferencesResponse().setTotal(2).setRelatedAspects(new RelatedAspectArray());
    when(entityService.captureDeleteCeiling(any(), eq(URN))).thenReturn(Optional.of(CAPTURED));
    when(entityService.deleteUrn(any(), eq(URN), any(DeleteCeiling.class)))
        .thenReturn(keyDeleted(URN, 5));
    when(entityService.deleteUrn(any(), eq(URN))).thenReturn(keyDeleted(URN, 6));
    when(deleteEntityService.deleteReferencesTo(any(), eq(URN), anyBoolean()))
        .thenReturn(referencesDeleted);
    when(timeseriesAspectService.deleteAspectValues(any(), anyString(), anyString(), any()))
        .thenReturn(new DeleteAspectValuesResult().setNumDocsDeleted(4L));
  }

  // ---- deleteEntity(op, urn)

  @Test
  public void deleteEntityWithoutDispatcherAndFlagOnIsBoundedByTheCapture() {
    service(true, null).deleteEntity(opContext, URN);

    verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    verify(entityService, never()).deleteUrn(any(), eq(URN));
  }

  @Test
  public void deleteEntityWithoutDispatcherAndFlagOffIsUnboundedWithoutACapture() {
    service(false, null).deleteEntity(opContext, URN);

    verify(entityService).deleteUrn(any(), eq(URN));
    verify(entityService, never()).captureDeleteCeiling(any(), any());
  }

  @Test
  public void deleteEntityTakenRunsNothingHere() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);

    final RollbackRunResult result = service(true, dispatcher).deleteEntity(opContext, URN);

    verify(dispatcher).dispatch(opContext, HardDeleteRequest.entity(URN, CAPTURED));
    assertTrue(result.getRollbackResults().isEmpty());
    assertEquals(result.getRowsDeletedFromEntityDeletion(), Integer.valueOf(0));
    verifyNoDelete();
  }

  @Test
  public void deleteEntityDeclinedRunsTodaysCodeAfterOneOffer() {
    service(true, dispatcher).deleteEntity(opContext, URN);

    verify(dispatcher, times(1)).dispatch(any(), any());
    verify(entityService, times(1)).captureDeleteCeiling(any(), eq(URN));
    verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
  }

  @Test
  public void deleteEntityWithTheFlagOffIsStillOffered() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);

    service(false, dispatcher).deleteEntity(opContext, URN);

    verify(dispatcher).dispatch(opContext, HardDeleteRequest.entity(URN, CAPTURED));
    verifyNoDelete();
  }

  // ---- offerVersionSet

  @Test
  public void aVersionSetIsOfferedWithTheVersionsItHasNow() {
    final DeleteCeiling headVersions = new DeleteCeiling(Map.of("status", 7L), 70L);
    when(entityService.captureDeleteCeiling(any(), eq(OTHER)))
        .thenReturn(Optional.of(headVersions));
    when(dispatcher.dispatch(any(), any())).thenReturn(true);

    assertEquals(
        service(false, dispatcher).offerVersionSet(opContext, URN, OTHER, true),
        HardDeleteDispatcher.Outcome.QUEUED);

    verify(dispatcher)
        .dispatch(
            opContext,
            HardDeleteRequest.versionSet(URN, CAPTURED, new VersionSetArgs(OTHER, headVersions)));
    verifyNoDelete();
  }

  /** A HEAD that is kept, or gone, has no versions to bound a delete of it. */
  @Test
  public void aVersionSetIsOfferedWithoutHeadVersionsWhenHeadIsNotDeleted() {
    when(entityService.captureDeleteCeiling(any(), eq(OTHER))).thenReturn(Optional.empty());

    service(false, dispatcher).offerVersionSet(opContext, URN, OTHER, false);
    service(false, dispatcher).offerVersionSet(opContext, URN, OTHER, true);

    verify(dispatcher, times(2))
        .dispatch(
            opContext,
            HardDeleteRequest.versionSet(URN, CAPTURED, new VersionSetArgs(OTHER, null)));
  }

  @Test
  public void aVersionSetIsDeclinedWithoutAReadWhenThereIsNoDispatcher() {
    assertEquals(
        service(true, null).offerVersionSet(opContext, URN, null, false),
        HardDeleteDispatcher.Outcome.DECLINED);

    verify(entityService, never()).captureDeleteCeiling(any(), any());
  }

  /** Each kind's args are its own: a request can't carry another kind's, or miss its own. */
  @Test
  public void aRequestTakesOnlyItsKindsArgs() {
    final VersionSetArgs args = new VersionSetArgs(null, null);
    assertThrows(
        IllegalArgumentException.class,
        () -> new HardDeleteRequest(URN, DeleteKind.ENTITY, CAPTURED, args));
    assertThrows(
        IllegalArgumentException.class,
        () -> new HardDeleteRequest(URN, DeleteKind.ENTITY_AND_TIMESERIES, CAPTURED, args));
    assertThrows(
        IllegalArgumentException.class,
        () -> new HardDeleteRequest(URN, DeleteKind.VERSION_SET, CAPTURED, null));
  }

  // ---- deleteEntity(op, urn), continued

  @Test
  public void deleteEntityOfAnAbsentEntityIsNotOfferedAndRunsTodaysCode() {
    when(entityService.captureDeleteCeiling(any(), eq(URN))).thenReturn(Optional.empty());

    service(true, dispatcher).deleteEntity(opContext, URN);

    verifyNoInteractions(dispatcher);
    verify(entityService, never()).deleteUrn(any(), eq(URN), any(DeleteCeiling.class));
  }

  @Test
  public void deleteEntityPartialThrowsTodaysError() {
    when(entityService.deleteUrn(any(), eq(URN), any(DeleteCeiling.class)))
        .thenReturn(aspectDeleted(URN));

    expectThrows(
        IllegalStateException.class, () -> service(true, dispatcher).deleteEntity(opContext, URN));
  }

  /** Every entity's versions are captured before the first is deleted. */
  @Test
  public void deleteEntitiesCapturesAllBeforeDeletingAny() {
    final DeleteCeiling other = new DeleteCeiling(Map.of("datasetKey", 1L), 9L);
    when(entityService.captureDeleteCeiling(any(), eq(OTHER))).thenReturn(Optional.of(other));
    when(entityService.deleteUrn(any(), eq(OTHER), any(DeleteCeiling.class)))
        .thenReturn(keyDeleted(OTHER, 1));

    final List<RollbackRunResult> results =
        service(true, dispatcher).deleteEntities(opContext, List.of(URN, OTHER));

    assertEquals(results.size(), 2);
    final InOrder inOrder = inOrder(entityService, dispatcher);
    inOrder.verify(entityService).captureDeleteCeiling(any(), eq(URN));
    inOrder.verify(entityService).captureDeleteCeiling(any(), eq(OTHER));
    inOrder
        .verify(dispatcher)
        .dispatchOneOfMany(opContext, HardDeleteRequest.entity(URN, CAPTURED));
    inOrder.verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    inOrder.verify(dispatcher).dispatchOneOfMany(opContext, HardDeleteRequest.entity(OTHER, other));
    inOrder.verify(entityService).deleteUrn(any(), eq(OTHER), eq(other));
    verify(dispatcher, never()).dispatch(any(), any());
  }

  /** A request with one urn is offered as a single delete, not as one of many. */
  @Test
  public void deleteEntitiesOfOneUrnIsOfferedAsASingleDelete() {
    service(true, dispatcher).deleteEntities(opContext, List.of(URN));

    verify(dispatcher).dispatch(opContext, HardDeleteRequest.entity(URN, CAPTURED));
    verify(dispatcher, never()).dispatchOneOfMany(any(), any());
  }

  // ---- deleteReferencesThenEntity(op, urn, runHere)

  /** The graph references go first and the entity is gone when the call returns. */
  @Test
  public void deleteReferencesThenEntityWithoutDispatcherDeletesBeforeReturning() {
    final HardDeleteService.ReferenceCleanup references =
        service(true, null).deleteReferencesThenEntity(opContext, URN, Supplier::get);

    final InOrder inOrder = inOrder(deleteEntityService, entityService);
    inOrder.verify(entityService).validateKeyDelete(opContext, URN);
    inOrder.verify(deleteEntityService).countGraphReferrers(opContext, URN);
    inOrder.verify(deleteEntityService).deleteGraphReferences(opContext, URN);
    inOrder.verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean(), anyList());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
    assertEquals(
        references.choice(), HardDeleteService.ReferenceCleanup.Choice.REFERENCES_THEN_ENTITY);

    references.run();

    verify(deleteEntityService).deleteReferencesTo(opContext, URN, List.of(), true);
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), isNull(), anyBoolean());
  }

  @Test
  public void deleteReferencesThenEntityWithTheFlagOffDeletesUnbounded() {
    service(false, null).deleteReferencesThenEntity(opContext, URN, Supplier::get).run();

    final InOrder inOrder = inOrder(deleteEntityService, entityService);
    inOrder.verify(entityService).validateKeyDelete(opContext, URN);
    inOrder.verify(deleteEntityService).countGraphReferrers(opContext, URN);
    inOrder.verify(deleteEntityService).deleteGraphReferences(opContext, URN);
    inOrder.verify(entityService).deleteUrn(any(), eq(URN));
    inOrder.verify(deleteEntityService).deleteReferencesTo(opContext, URN, List.of(), true);
    verify(entityService, never()).deleteUrn(any(), eq(URN), any(DeleteCeiling.class));
  }

  @Test
  public void deleteReferencesThenEntityTakenRunsNothingHere() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);

    final HardDeleteService.ReferenceCleanup references =
        service(true, dispatcher).deleteReferencesThenEntity(opContext, URN, Supplier::get);
    references.run();

    assertSame(references, HardDeleteService.HANDED_OFF);
    assertEquals(references.choice(), HardDeleteService.ReferenceCleanup.Choice.HANDED_OFF);
    verify(dispatcher).dispatch(opContext, HardDeleteRequest.entityAndReferences(URN, CAPTURED));
    verifyNoDelete();
    verify(entityService, never()).validateKeyDelete(any(), any());
    verifyNoInteractions(deleteEntityService);
  }

  /** A dispatcher that ran the delete itself leaves nothing to run, and the entity is gone. */
  @Test
  public void deleteReferencesThenEntityDoneByTheDispatcherRunsNothingHere() {
    doReturn(HardDeleteDispatcher.Offer.of(HardDeleteDispatcher.Outcome.DONE))
        .when(dispatcher)
        .offer(any(), any());

    final HardDeleteService.ReferenceCleanup references =
        service(true, dispatcher).deleteReferencesThenEntity(opContext, URN, Supplier::get);
    references.run();

    assertNotSame(references, HardDeleteService.HANDED_OFF);
    assertEquals(
        references.choice(), HardDeleteService.ReferenceCleanup.Choice.REFERENCES_THEN_ENTITY);
    verifyNoDelete();
    verifyNoInteractions(deleteEntityService);
  }

  /** Declined: everything runs here through the caller's runner, never re-offered. */
  @Test
  public void deleteReferencesThenEntityDeclinedRunsHereAfterOneOffer() {
    final List<String> ranBy = new ArrayList<>();

    service(true, dispatcher)
        .deleteReferencesThenEntity(
            opContext,
            URN,
            cleanup -> {
              ranBy.add("caller");
              return cleanup.get();
            })
        .run();

    verify(dispatcher, times(1)).dispatch(any(), any());
    verify(dispatcher).dispatch(opContext, HardDeleteRequest.entityAndReferences(URN, CAPTURED));
    final InOrder inOrder = inOrder(deleteEntityService, entityService);
    inOrder.verify(deleteEntityService).countGraphReferrers(opContext, URN);
    inOrder.verify(deleteEntityService).deleteGraphReferences(opContext, URN);
    inOrder.verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    inOrder.verify(deleteEntityService).deleteReferencesTo(opContext, URN, List.of(), true);
    // The count, the graph removal with the entity delete, and the cleanup each run through it.
    assertEquals(ranBy, List.of("caller", "caller", "caller"));
  }

  @Test
  public void deleteReferencesThenEntityWithTheFlagOffIsStillOffered() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);

    service(false, dispatcher).deleteReferencesThenEntity(opContext, URN, Supplier::get).run();

    verify(dispatcher).dispatch(opContext, HardDeleteRequest.entityAndReferences(URN, CAPTURED));
    verifyNoDelete();
  }

  /** A delete the validators refuse changes nothing: no reference is removed first. */
  @Test
  public void deleteReferencesThenEntityRefusedDeleteLeavesReferencesAndEntity() {
    doThrow(new IllegalArgumentException("delete refused"))
        .when(entityService)
        .validateKeyDelete(opContext, URN);

    expectThrows(
        IllegalArgumentException.class,
        () -> service(true, null).deleteReferencesThenEntity(opContext, URN, Supplier::get));

    verifyNoDelete();
    verifyNoInteractions(deleteEntityService);
  }

  /** A graph-page failure leaves the entity, and does not run the rest of the cleanup. */
  @Test
  public void deleteReferencesThenEntityGraphPageFailureSkipsTheEntityDelete() {
    doThrow(new IllegalStateException("scroll failed"))
        .when(deleteEntityService)
        .deleteGraphReferences(opContext, URN);

    expectThrows(
        IllegalStateException.class,
        () -> service(true, null).deleteReferencesThenEntity(opContext, URN, Supplier::get));

    verifyNoDelete();
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean(), anyList());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
  }

  /** The entity delete fails after the graph pages. Non-graph references are left in place. */
  @Test
  public void deleteReferencesThenEntityPartialLeavesTheNonGraphReferences() {
    when(entityService.deleteUrn(any(), eq(URN), any(DeleteCeiling.class)))
        .thenReturn(aspectDeleted(URN));

    expectThrows(
        IllegalStateException.class,
        () -> service(true, dispatcher).deleteReferencesThenEntity(opContext, URN, Supplier::get));

    verify(deleteEntityService).deleteGraphReferences(opContext, URN);
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean(), anyList());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
  }

  /**
   * A failed graph removal is run again by the caller's runner, with the delete. The count already
   * ran in its own step and is not repeated.
   */
  @Test
  public void deleteReferencesThenEntityRetriesTheFailedStep() {
    doThrow(new IllegalStateException("transient"))
        .doNothing()
        .when(deleteEntityService)
        .deleteGraphReferences(opContext, URN);

    final HardDeleteService.ReferenceCleanup references =
        service(true, null)
            .deleteReferencesThenEntity(
                opContext,
                URN,
                step -> {
                  try {
                    return step.get();
                  } catch (IllegalStateException e) {
                    return step.get();
                  }
                });

    verify(deleteEntityService, times(1)).countGraphReferrers(opContext, URN);
    verify(deleteEntityService, times(2)).deleteGraphReferences(opContext, URN);
    verify(entityService, times(1)).deleteUrn(any(), eq(URN), eq(CAPTURED));
    assertEquals(
        references.choice(), HardDeleteService.ReferenceCleanup.Choice.REFERENCES_THEN_ENTITY);
  }

  /**
   * An absent entity (a retry after its key delete): its references are offered, and the entities
   * that still depend on it are deleted here. Its key is not deleted again.
   */
  @Test
  public void deleteReferencesThenEntityOfAnAbsentEntityOffersReferencesAndDeletesDependents() {
    final Urn dependent = UrnUtils.getUrn("urn:li:assertion:dependent");
    dependsOnAbsentUrn(dependent);
    when(dispatcher.dispatch(opContext, HardDeleteRequest.references(URN))).thenReturn(true);

    final HardDeleteService.ReferenceCleanup references =
        service(true, dispatcher).deleteReferencesThenEntity(opContext, URN, Supplier::get);
    references.run();

    // Only the references were taken: the entity was already gone here, so not HANDED_OFF.
    assertNotSame(references, HardDeleteService.HANDED_OFF);
    verify(dispatcher, times(1)).dispatch(any(), any());
    verify(deleteEntityService).findDependents(any(), eq(URN), anyInt());
    verify(deleteEntityService, never()).deleteGraphReferences(any(), any());
    verify(deleteEntityService, never()).countGraphReferrers(any(), any());
    verify(deleteEntityService).deleteReferencesTo(opContext, dependent, false);
    verify(entityService).deleteUrn(any(), eq(dependent), any(DeleteCeiling.class));
    verify(deleteEntityService, never()).deleteReferencesTo(any(), eq(URN), anyBoolean());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), eq(URN), any(), anyBoolean());
    verify(entityService, never()).deleteUrn(any(), eq(URN), any(DeleteCeiling.class));
    verify(entityService, never()).deleteUrn(any(), eq(URN));
  }

  /**
   * An absent entity that stays here: its dependents are deleted, then the cleanup cleans its
   * references. The graph is not paged or counted first, and its key is not deleted again.
   */
  @Test
  public void deleteReferencesThenEntityOfAnAbsentEntityCleansReferencesAndDeletesDependents() {
    final Urn dependent = UrnUtils.getUrn("urn:li:assertion:dependent");
    dependsOnAbsentUrn(dependent);

    final HardDeleteService.ReferenceCleanup references =
        service(true, dispatcher).deleteReferencesThenEntity(opContext, URN, Supplier::get);
    verify(entityService).deleteUrn(any(), eq(dependent), any(DeleteCeiling.class));
    verify(deleteEntityService, never()).deleteReferencesTo(any(), eq(URN), anyBoolean());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), eq(URN), any(), anyBoolean());
    references.run();

    verify(deleteEntityService).findDependents(any(), eq(URN), anyInt());
    verify(deleteEntityService).deleteReferencesTo(opContext, dependent, false);
    verify(deleteEntityService).deleteReferencesTo(opContext, URN, null, true);
    verify(deleteEntityService, never()).deleteGraphReferences(any(), any());
    verify(deleteEntityService, never()).countGraphReferrers(any(), any());
    assertEquals(references.choice(), HardDeleteService.ReferenceCleanup.Choice.PENDING);
    verify(entityService, never()).deleteUrn(any(), eq(URN), any(DeleteCeiling.class));
    verify(entityService, never()).deleteUrn(any(), eq(URN));
  }

  /**
   * A dependent whose key delete the validators refuse keeps its references and timeseries values:
   * the checks run before anything of it is removed. The request fails.
   */
  @Test
  public void aDependentWhoseDeleteIsRefusedKeepsItsReferencesAndTimeseries() {
    final Urn dependent = UrnUtils.getUrn("urn:li:assertion:dependent");
    dependsOnAbsentUrn(dependent);
    doThrow(new IllegalStateException("refused"))
        .when(entityService)
        .validateKeyDelete(any(), eq(dependent));

    expectThrows(
        IllegalStateException.class,
        () -> service(true, dispatcher).deleteReferencesThenEntity(opContext, URN, Supplier::get));

    verify(deleteEntityService, never()).deleteReferencesTo(any(), eq(dependent), anyBoolean());
    verify(deleteEntityService, never())
        .deleteReferencesTo(any(), eq(dependent), any(), anyBoolean());
    verify(timeseriesAspectService, never())
        .deleteAspectValues(any(), anyString(), anyString(), any());
    verify(entityService, never()).deleteUrn(any(), eq(dependent), any(DeleteCeiling.class));
  }

  /**
   * The pre-check refuses what a delete here would refuse, before the caller writes anything: more
   * dependents than the limit with REFUSE. Within the limit, with SKIP, or with a dispatcher that
   * may take the delete, it refuses nothing, and it never deletes.
   */
  @Test
  public void refuseIfDependentsOverLimitDecidesAsTheDeleteHere() {
    final Urn dependent = UrnUtils.getUrn("urn:li:assertion:dependent");
    when(deleteEntityService.isDeleteDependentsEnabled()).thenReturn(true);
    when(deleteEntityService.getDependentDeleteLimit()).thenReturn(0);
    when(deleteEntityService.findDependents(any(), eq(URN), anyInt()))
        .thenReturn(List.of(dependent));

    expectThrows(
        GraphReferenceLimitExceededException.class,
        () ->
            service(true, null, LIMIT, GraphReferenceOverLimit.REFUSE)
                .refuseIfDependentsOverLimit(opContext, URN));
    service(true, null, LIMIT, GraphReferenceOverLimit.SKIP)
        .refuseIfDependentsOverLimit(opContext, URN);
    service(true, dispatcher, LIMIT, GraphReferenceOverLimit.REFUSE)
        .refuseIfDependentsOverLimit(opContext, URN);
    when(deleteEntityService.getDependentDeleteLimit()).thenReturn(1);
    service(true, null, LIMIT, GraphReferenceOverLimit.REFUSE)
        .refuseIfDependentsOverLimit(opContext, URN);

    // Read only by the two REFUSE calls without a dispatcher.
    verify(deleteEntityService, times(2)).findDependents(any(), eq(URN), anyInt());
    verifyNoDelete();
    verifyNoInteractions(dispatcher);
  }

  /** {@link #URN} is gone, and {@code dependent}, which still depends on it, exists. */
  private void dependsOnAbsentUrn(final Urn dependent) {
    when(entityService.captureDeleteCeiling(any(), eq(URN))).thenReturn(Optional.empty());
    when(deleteEntityService.isDeleteDependentsEnabled()).thenReturn(true);
    when(deleteEntityService.getDependentDeleteLimit()).thenReturn(LIMIT);
    when(deleteEntityService.findDependents(any(), eq(URN), anyInt()))
        .thenReturn(List.of(dependent));
    when(deleteEntityService.isDependent(any(), eq(URN), eq(dependent))).thenReturn(true);
    when(entityService.captureDeleteCeiling(any(), eq(dependent)))
        .thenReturn(Optional.of(new DeleteCeiling(Map.of("assertionKey", 1L), 3L)));
    when(entityService.deleteUrn(any(), eq(dependent), any(DeleteCeiling.class)))
        .thenReturn(keyDeleted(dependent, 1));
  }

  /**
   * A skip reads a sample of the referrers for its warning, after the count and before the key
   * delete drops the edges. A delete that cleans, or one that is refused, reads none.
   */
  @Test
  public void deleteReferencesThenEntityReadsTheReferrerSampleOnlyWhenSkipping() {
    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(LIMIT + 1);
    when(deleteEntityService.sampleGraphReferrers(
            opContext, URN, HardDeleteService.SKIPPED_REFERRERS_LOGGED))
        .thenReturn(List.of(new RelatedEntity("OwnedBy", "urn:li:corpuser:a")));

    service(true, null).deleteReferencesThenEntity(opContext, URN, Supplier::get);

    final InOrder inOrder = inOrder(entityService, deleteEntityService);
    inOrder.verify(deleteEntityService).countGraphReferrers(opContext, URN);
    inOrder
        .verify(deleteEntityService)
        .sampleGraphReferrers(opContext, URN, HardDeleteService.SKIPPED_REFERRERS_LOGGED);
    inOrder.verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
  }

  @Test
  public void deleteReferencesThenEntityReadsNoReferrerSampleWhenItCleansOrRefuses() {
    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(LIMIT);
    service(true, null).deleteReferencesThenEntity(opContext, URN, Supplier::get);

    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(LIMIT + 1);
    expectThrows(
        GraphReferenceLimitExceededException.class,
        () ->
            service(true, null, LIMIT, GraphReferenceOverLimit.REFUSE)
                .deleteReferencesThenEntity(opContext, URN, Supplier::get));

    verify(deleteEntityService, never()).sampleGraphReferrers(any(), any(), anyInt());
  }

  /** The sample is only a diagnostic: failing to read it does not fail the delete. */
  @Test
  public void deleteReferencesThenEntityStillDeletesWhenTheReferrerSampleFails() {
    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(LIMIT + 1);
    when(deleteEntityService.sampleGraphReferrers(any(), eq(URN), anyInt()))
        .thenThrow(new IllegalStateException("graph read failed"));

    final HardDeleteService.ReferenceCleanup references =
        service(true, null).deleteReferencesThenEntity(opContext, URN, Supplier::get);

    verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    assertEquals(references.choice(), HardDeleteService.ReferenceCleanup.Choice.ENTITY_ONLY);
  }

  /** Exactly the limit still cleans. */
  @Test
  public void deleteReferencesThenEntityAtTheLimitCleansThenDeletes() {
    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(LIMIT);

    final HardDeleteService.ReferenceCleanup references =
        service(true, null).deleteReferencesThenEntity(opContext, URN, Supplier::get);

    verify(deleteEntityService).deleteGraphReferences(opContext, URN);
    verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    assertEquals(
        references.choice(), HardDeleteService.ReferenceCleanup.Choice.REFERENCES_THEN_ENTITY);
  }

  /**
   * One more than the limit, when refusing: the delete is refused before anything is removed, and
   * the refusal is never handed to the runner for the cleanup and delete step.
   */
  @Test
  public void deleteReferencesThenEntityOverTheLimitIsRefusedBeforeAnythingIsRemoved() {
    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(LIMIT + 1);
    final List<Integer> steps = new ArrayList<>();

    expectThrows(
        GraphReferenceLimitExceededException.class,
        () ->
            service(true, null, LIMIT, GraphReferenceOverLimit.REFUSE)
                .deleteReferencesThenEntity(
                    opContext,
                    URN,
                    step -> {
                      steps.add(steps.size());
                      return step.get();
                    }));

    assertEquals(steps.size(), 1, "only the count step ran");
    verifyNoDelete();
    verify(deleteEntityService, never()).deleteGraphReferences(any(), any());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean(), anyList());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
  }

  /**
   * Over the limit, when skipping: the entity is deleted without the graph references, the count
   * ran first, and the cleanup still removes the references that are not graph edges.
   */
  @Test
  public void deleteReferencesThenEntityOverTheLimitSkipsTheGraphReferences() {
    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(LIMIT + 1);
    final List<String> steps = new ArrayList<>();

    final HardDeleteService.ReferenceCleanup references =
        service(true, null)
            .deleteReferencesThenEntity(
                opContext,
                URN,
                step -> {
                  steps.add("step");
                  return step.get();
                });

    assertEquals(steps.size(), 2, "the count, then the delete");
    assertEquals(references.choice(), HardDeleteService.ReferenceCleanup.Choice.ENTITY_ONLY);
    final InOrder inOrder = inOrder(entityService, deleteEntityService);
    inOrder.verify(entityService).validateKeyDelete(opContext, URN);
    inOrder.verify(deleteEntityService).countGraphReferrers(opContext, URN);
    inOrder.verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    verify(deleteEntityService, never()).deleteGraphReferences(any(), any());

    references.run();

    verify(deleteEntityService).deleteReferencesTo(opContext, URN, List.of(), true);
  }

  /** The skip is counted once the entity is deleted. */
  @Test
  public void deleteReferencesThenEntityOverTheLimitCountsTheSkip() {
    when(deleteEntityService.countGraphReferrers(any(), eq(URN))).thenReturn(LIMIT + 1);
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    service(true, null).deleteReferencesThenEntity(contextWith(registry), URN, Supplier::get);

    assertEquals(skipped(registry), 1.0);
  }

  /** A delete that fails is not counted as a skip, and nothing else is removed. */
  @Test
  public void deleteReferencesThenEntityOverTheLimitDoesNotCountAFailedDelete() {
    when(deleteEntityService.countGraphReferrers(any(), eq(URN))).thenReturn(LIMIT + 1);
    when(entityService.deleteUrn(any(), eq(URN), any(DeleteCeiling.class)))
        .thenThrow(new IllegalStateException("delete failed"));
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    expectThrows(
        IllegalStateException.class,
        () ->
            service(true, null)
                .deleteReferencesThenEntity(contextWith(registry), URN, Supplier::get));

    assertEquals(skipped(registry), 0.0);
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean(), anyList());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
  }

  /** A delete at the limit removes the graph references, so nothing was skipped. */
  @Test
  public void deleteReferencesThenEntityAtTheLimitRecordsNoSkip() {
    when(deleteEntityService.countGraphReferrers(any(), eq(URN))).thenReturn(LIMIT);
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    service(true, null).deleteReferencesThenEntity(contextWith(registry), URN, Supplier::get);

    assertEquals(skipped(registry), 0.0);
  }

  /** Every referrer is over a limit of 0: skipping then never removes graph references. */
  @Test
  public void deleteReferencesThenEntityWithAZeroLimitSkipsAnyReferrer() {
    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(1);

    final HardDeleteService.ReferenceCleanup references =
        service(true, null, 0, GraphReferenceOverLimit.SKIP)
            .deleteReferencesThenEntity(opContext, URN, Supplier::get);

    verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    verify(deleteEntityService, never()).deleteGraphReferences(any(), any());
    assertEquals(references.choice(), HardDeleteService.ReferenceCleanup.Choice.ENTITY_ONLY);
  }

  /** With nothing pointing at the entity a limit of 0 is not exceeded. */
  @Test
  public void deleteReferencesThenEntityWithAZeroLimitAndNoReferrersCleansThenDeletes() {
    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(0);

    final HardDeleteService.ReferenceCleanup references =
        service(true, null, 0, GraphReferenceOverLimit.SKIP)
            .deleteReferencesThenEntity(opContext, URN, Supplier::get);

    verify(deleteEntityService).deleteGraphReferences(opContext, URN);
    verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    assertEquals(
        references.choice(), HardDeleteService.ReferenceCleanup.Choice.REFERENCES_THEN_ENTITY);
  }

  /** When refusing, a limit of 0 refuses any entity that has a referrer. */
  @Test
  public void deleteReferencesThenEntityWithAZeroLimitRefusesAnyReferrerWhenRefusing() {
    when(deleteEntityService.countGraphReferrers(opContext, URN)).thenReturn(1);

    expectThrows(
        GraphReferenceLimitExceededException.class,
        () ->
            service(true, null, 0, GraphReferenceOverLimit.REFUSE)
                .deleteReferencesThenEntity(opContext, URN, Supplier::get));

    verifyNoDelete();
  }

  /** A failed count leaves the entity, and does not remove references. */
  @Test
  public void deleteReferencesThenEntityCountFailureLeavesTheEntity() {
    when(deleteEntityService.countGraphReferrers(opContext, URN))
        .thenThrow(new IllegalStateException("count failed"));

    expectThrows(
        IllegalStateException.class,
        () -> service(true, null).deleteReferencesThenEntity(opContext, URN, Supplier::get));

    verifyNoDelete();
    verify(deleteEntityService, never()).deleteGraphReferences(any(), any());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean(), anyList());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), anyBoolean());
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
  }

  @Test
  public void graphReferenceCleanupLimitRejectsANegativeValue() {
    expectThrows(
        IllegalArgumentException.class,
        () ->
            new HardDeleteService(
                entityService,
                deleteEntityService,
                timeseriesAspectService,
                new ReliableHardDelete(entityService, true),
                null,
                -1,
                GraphReferenceOverLimit.SKIP,
                List::of));
  }

  // ---- deleteEntityAndTimeseries(op, urn, aspects, start, end)

  @Test
  public void deleteEntityAndTimeseriesWithoutDispatcherRunsTodaysCode() {
    final DeleteEntityResponse response =
        service(true, null)
            .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    verify(timeseriesAspectService)
        .deleteAspectValues(any(), eq("dataset"), eq("datasetProfile"), eq(windowFilter()));
    assertEquals(response.getRows(), Long.valueOf(5L));
    assertEquals(response.getTimeseriesRows(), Long.valueOf(4L));
    verify(entityService, never()).countUrnRows(any(), any());
    verify(timeseriesAspectService, never()).countByFilter(any(), any(), any(), any());
  }

  @Test
  public void deleteEntityAndTimeseriesWithTheFlagOffIsUnbounded() {
    final DeleteEntityResponse response =
        service(false, null)
            .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    verify(entityService).deleteUrn(any(), eq(URN));
    assertEquals(response.getRows(), Long.valueOf(6L));
    assertEquals(response.getTimeseriesRows(), Long.valueOf(4L));
  }

  @Test
  public void deleteEntityAndTimeseriesTakenRunsNothingHereAndReportsWhatIsThere() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);
    when(entityService.countUrnRows(any(), eq(URN))).thenReturn(9);
    final OperationContext timeseriesContext = mock(OperationContext.class);
    when(timeseriesAspectService.countByFilter(
            eq(timeseriesContext), eq("dataset"), eq("datasetProfile"), eq(windowFilter())))
        .thenReturn(3L);
    when(timeseriesAspectService.countByFilter(
            eq(timeseriesContext), eq("dataset"), eq("operation"), eq(windowFilter())))
        .thenReturn(5L);

    final DeleteEntityResponse response =
        service(true, dispatcher)
            .deleteEntityAndTimeseries(opContext, timeseriesContext, URN, TWO_ASPECTS, START, END);

    verify(dispatcher)
        .dispatch(
            opContext,
            HardDeleteRequest.entityAndTimeseries(URN, CAPTURED, TWO_ASPECTS, START, END));
    assertEquals(response.getRows(), Long.valueOf(9L));
    assertEquals(response.getTimeseriesRows(), Long.valueOf(8L));
    assertTrue(response.hasQueued() && response.isQueued());
    verifyNoDelete();
    verify(timeseriesAspectService, never()).deleteAspectValues(any(), any(), any(), any());
    // The count runs under the caller's timeseries authz context, as the delete does.
    verify(timeseriesAspectService, never())
        .countByFilter(eq(opContext), anyString(), anyString(), any());
  }

  /** The delete is already submitted: a failed count is -1, never a failed request. */
  @Test
  public void deleteEntityAndTimeseriesTakenStillAnswersWhenACountFails() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);
    when(entityService.countUrnRows(any(), eq(URN))).thenThrow(new IllegalStateException("db"));
    stubTimeseriesCount("datasetProfile", 3L);

    final DeleteEntityResponse response =
        service(true, dispatcher)
            .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    assertEquals(response.getRows(), Long.valueOf(-1L));
    assertEquals(response.getTimeseriesRows(), Long.valueOf(3L));
    assertTrue(response.isQueued());
  }

  @Test
  public void deleteEntityAndTimeseriesTakenAnswersWhenTheTimeseriesCountFails() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);
    when(entityService.countUrnRows(any(), eq(URN))).thenReturn(9);
    when(timeseriesAspectService.countByFilter(any(), anyString(), anyString(), any()))
        .thenThrow(new IllegalStateException("es"));

    final DeleteEntityResponse response =
        service(true, dispatcher)
            .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    assertEquals(response.getRows(), Long.valueOf(9L));
    assertEquals(response.getTimeseriesRows(), Long.valueOf(-1L));
    assertTrue(response.isQueued());
  }

  /** A DAO that cannot count (Cassandra) answers -1; it passes through. */
  @Test
  public void deleteEntityAndTimeseriesTakenPassesAnUnsupportedRowCountThrough() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);
    when(entityService.countUrnRows(any(), eq(URN))).thenReturn(-1);

    final DeleteEntityResponse response =
        service(true, dispatcher)
            .deleteEntityAndTimeseries(opContext, opContext, URN, List.of(), START, END);

    assertEquals(response.getRows(), Long.valueOf(-1L));
    assertEquals(response.getTimeseriesRows(), Long.valueOf(0L));
    verifyNoInteractions(timeseriesAspectService);
  }

  /** The count reads the window the delete deletes, so the two cannot drift apart. */
  @Test
  public void deleteEntityAndTimeseriesTakenCountsTheSameWindowItDeletes() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);

    service(true, dispatcher)
        .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);
    service(true, null).deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    verify(timeseriesAspectService)
        .countByFilter(any(), eq("dataset"), eq("datasetProfile"), eq(windowFilter()));
    verify(timeseriesAspectService)
        .deleteAspectValues(any(), eq("dataset"), eq("datasetProfile"), eq(windowFilter()));
  }

  /** Declined: today's delete runs here and reports its own counts, not the ones read first. */
  @Test
  public void deleteEntityAndTimeseriesDeclinedRunsTodaysCodeAfterOneOffer() {
    when(entityService.countUrnRows(any(), eq(URN))).thenReturn(9);

    final DeleteEntityResponse response =
        service(true, dispatcher)
            .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    verify(dispatcher, times(1)).dispatch(any(), any());
    verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    verify(timeseriesAspectService)
        .deleteAspectValues(any(), eq("dataset"), eq("datasetProfile"), eq(windowFilter()));
    assertEquals(response.getRows(), Long.valueOf(5L));
    assertEquals(response.getTimeseriesRows(), Long.valueOf(4L));
  }

  /**
   * A delete the dispatcher runs itself is gone when the offer returns, so the counts are read
   * before it: they are what the delete removes. Done here is not queued.
   */
  @Test
  public void deleteEntityAndTimeseriesDoneByTheDispatcherReportsWhatItRemovedWithoutQueued() {
    doReturn(HardDeleteDispatcher.Offer.of(HardDeleteDispatcher.Outcome.DONE))
        .when(dispatcher)
        .offer(any(), any());
    when(entityService.countUrnRows(any(), eq(URN))).thenReturn(9);
    when(timeseriesAspectService.countByFilter(any(), anyString(), anyString(), any()))
        .thenReturn(30L);

    final DeleteEntityResponse response =
        service(true, dispatcher)
            .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    final InOrder inOrder = inOrder(entityService, timeseriesAspectService, dispatcher);
    inOrder.verify(entityService).countUrnRows(opContext, URN);
    inOrder.verify(timeseriesAspectService).countByFilter(any(), anyString(), anyString(), any());
    inOrder.verify(dispatcher).offer(any(), any());
    verify(entityService, never()).deleteUrn(any(), any(), any(DeleteCeiling.class));
    assertEquals(response.getRows(), Long.valueOf(9L));
    assertEquals(response.getTimeseriesRows(), Long.valueOf(30L));
    assertFalse(response.hasQueued());
  }

  /** Queued: the same counts, read before the job can start, and queued is set. */
  @Test
  public void deleteEntityAndTimeseriesQueuedCountsBeforeTheOffer() {
    doReturn(HardDeleteDispatcher.Offer.of(HardDeleteDispatcher.Outcome.QUEUED))
        .when(dispatcher)
        .offer(any(), any());
    when(entityService.countUrnRows(any(), eq(URN))).thenReturn(9);

    final DeleteEntityResponse response =
        service(true, dispatcher)
            .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    final InOrder inOrder = inOrder(entityService, dispatcher);
    inOrder.verify(entityService).countUrnRows(opContext, URN);
    inOrder.verify(dispatcher).offer(any(), any());
    assertEquals(response.getRows(), Long.valueOf(9L));
    assertTrue(response.isQueued());
  }

  @Test
  public void deleteEntityAndTimeseriesDeclinedDoesNotReportQueued() {
    final DeleteEntityResponse response =
        service(true, dispatcher)
            .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    assertFalse(response.hasQueued());
  }

  @Test
  public void deleteEntityAndTimeseriesWithTheFlagOffIsStillOffered() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);
    when(entityService.countUrnRows(any(), eq(URN))).thenReturn(9);

    final DeleteEntityResponse response =
        service(false, dispatcher)
            .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END);

    verify(dispatcher, times(1)).dispatch(any(), any());
    verifyNoDelete();
    assertEquals(response.getRows(), Long.valueOf(9L));
    assertTrue(response.isQueued());
  }

  /** PARTIAL throws before the timeseries values are deleted, as today. */
  @Test
  public void deleteEntityAndTimeseriesPartialLeavesTheTimeseries() {
    when(entityService.deleteUrn(any(), eq(URN), any(DeleteCeiling.class)))
        .thenReturn(aspectDeleted(URN));

    expectThrows(
        IllegalStateException.class,
        () ->
            service(true, dispatcher)
                .deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END));
    // Counted before the offer, but never deleted.
    verify(timeseriesAspectService, never()).deleteAspectValues(any(), any(), any(), any());
  }

  // ---- deleteReferences(op, urn)

  @Test
  public void deleteReferencesWithoutDispatcherRunsTodaysCode() {
    assertSame(service(true, null).deleteReferences(opContext, URN), referencesDeleted);
    verify(deleteEntityService).deleteReferencesTo(opContext, URN, false);
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), eq(true));
  }

  @Test
  public void deleteReferencesTakenRunsNothingHereAndReportsWhatIsThere() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);
    final DeleteReferencesResponse dryRun =
        new DeleteReferencesResponse().setTotal(7).setRelatedAspects(new RelatedAspectArray());
    when(deleteEntityService.deleteReferencesTo(any(), eq(URN), eq(true))).thenReturn(dryRun);

    final DeleteReferencesResponse response =
        service(true, dispatcher).deleteReferences(opContext, URN);

    verify(dispatcher).dispatch(opContext, HardDeleteRequest.references(URN));
    verify(deleteEntityService, times(1)).deleteReferencesTo(opContext, URN, true);
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), eq(false));
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
    assertEquals(response.getTotal(), Integer.valueOf(7));
    assertTrue(response.isQueued());
  }

  @Test
  public void deleteReferencesTakenStillAnswersWhenTheDryRunFails() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);
    when(deleteEntityService.deleteReferencesTo(any(), eq(URN), eq(true)))
        .thenThrow(new IllegalStateException("graph"));

    final DeleteReferencesResponse response =
        service(true, dispatcher).deleteReferences(opContext, URN);

    assertEquals(response.getTotal(), Integer.valueOf(-1));
    assertTrue(response.getRelatedAspects().isEmpty());
    assertTrue(response.isQueued());
  }

  @Test
  public void deleteReferencesDeclinedRunsTodaysCodeAfterOneOffer() {
    assertSame(service(true, dispatcher).deleteReferences(opContext, URN), referencesDeleted);

    verify(dispatcher, times(1)).dispatch(opContext, HardDeleteRequest.references(URN));
    verify(deleteEntityService).deleteReferencesTo(opContext, URN, false);
  }

  /** A cleanup the dispatcher runs itself reports the dry run read before it, without queued. */
  @Test
  public void deleteReferencesDoneByTheDispatcherReportsTheDryRunWithoutQueued() {
    doReturn(HardDeleteDispatcher.Offer.of(HardDeleteDispatcher.Outcome.DONE))
        .when(dispatcher)
        .offer(any(), any());
    final DeleteReferencesResponse dryRun =
        new DeleteReferencesResponse().setTotal(7).setRelatedAspects(new RelatedAspectArray());
    when(deleteEntityService.deleteReferencesTo(any(), eq(URN), eq(true))).thenReturn(dryRun);

    final DeleteReferencesResponse response =
        service(true, dispatcher).deleteReferences(opContext, URN);

    final InOrder inOrder = inOrder(deleteEntityService, dispatcher);
    inOrder.verify(deleteEntityService).deleteReferencesTo(opContext, URN, true);
    inOrder.verify(dispatcher).offer(opContext, HardDeleteRequest.references(URN));
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), eq(false));
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
    assertEquals(response.getTotal(), Integer.valueOf(7));
    assertFalse(response.hasQueued());
  }

  /**
   * The CLI's second call, after its entity delete dropped the graph edges: the dry run reads the
   * graph and finds nothing, but the dispatcher counted the referrers the delete kept. The larger
   * count is reported.
   */
  @Test
  public void deleteReferencesReportsTheDispatchersCountWhenTheGraphNoLongerHasTheReferrers() {
    doReturn(new HardDeleteDispatcher.Offer(HardDeleteDispatcher.Outcome.QUEUED, 8))
        .when(dispatcher)
        .offer(any(), any());
    when(deleteEntityService.deleteReferencesTo(any(), eq(URN), eq(true)))
        .thenReturn(
            new DeleteReferencesResponse().setTotal(0).setRelatedAspects(new RelatedAspectArray()));

    final DeleteReferencesResponse response =
        service(true, dispatcher).deleteReferences(opContext, URN);

    assertEquals(response.getTotal(), Integer.valueOf(8));
    assertTrue(response.isQueued());
  }

  /** The dry run's count wins when it is larger, e.g. a capped routing count. */
  @Test
  public void deleteReferencesKeepsTheDryRunWhenItCountsMore() {
    doReturn(new HardDeleteDispatcher.Offer(HardDeleteDispatcher.Outcome.DONE, 3))
        .when(dispatcher)
        .offer(any(), any());
    when(deleteEntityService.deleteReferencesTo(any(), eq(URN), eq(true)))
        .thenReturn(
            new DeleteReferencesResponse().setTotal(7).setRelatedAspects(new RelatedAspectArray()));

    final DeleteReferencesResponse response =
        service(true, dispatcher).deleteReferences(opContext, URN);

    assertEquals(response.getTotal(), Integer.valueOf(7));
    assertFalse(response.hasQueued());
  }

  /** A failed dry run (-1) still reports the dispatcher's count. */
  @Test
  public void deleteReferencesReportsTheDispatchersCountWhenTheDryRunFails() {
    doReturn(new HardDeleteDispatcher.Offer(HardDeleteDispatcher.Outcome.QUEUED, 8))
        .when(dispatcher)
        .offer(any(), any());
    when(deleteEntityService.deleteReferencesTo(any(), eq(URN), eq(true)))
        .thenThrow(new IllegalStateException("graph"));

    final DeleteReferencesResponse response =
        service(true, dispatcher).deleteReferences(opContext, URN);

    assertEquals(response.getTotal(), Integer.valueOf(8));
    assertTrue(response.isQueued());
  }

  @Test
  public void deleteReferencesDeclinedDoesNotReportQueued() {
    assertFalse(service(true, dispatcher).deleteReferences(opContext, URN).hasQueued());
  }

  @Test
  public void deleteReferencesWithTheFlagOffIsStillOffered() {
    when(dispatcher.dispatch(any(), any())).thenReturn(true);
    when(deleteEntityService.deleteReferencesTo(any(), eq(URN), eq(true)))
        .thenReturn(
            new DeleteReferencesResponse().setTotal(7).setRelatedAspects(new RelatedAspectArray()));

    final DeleteReferencesResponse response =
        service(false, dispatcher).deleteReferences(opContext, URN);

    verify(dispatcher).dispatch(opContext, HardDeleteRequest.references(URN));
    verify(deleteEntityService, times(1)).deleteReferencesTo(opContext, URN, true);
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), eq(false));
    verify(deleteEntityService, never()).deleteReferencesTo(any(), any(), any(), anyBoolean());
    assertEquals(response.getTotal(), Integer.valueOf(7));
    assertTrue(response.isQueued());
  }

  // ---- the column entities of a dataset

  private static final Urn COLUMN = SchemaFieldUtils.generateSchemaFieldUrn(URN, "id");
  private static final DeleteCeiling COLUMN_CAPTURED =
      new DeleteCeiling(Map.of("schemaFieldKey", 1L), 8L);

  /** The dataset names one column that has an entity. */
  private void storeColumn(final int limit) {
    when(deleteEntityService.isDeleteDependentsEnabled()).thenReturn(true);
    when(deleteEntityService.isDeleteColumnsEnabled()).thenReturn(true);
    when(deleteEntityService.getDependentDeleteLimit()).thenReturn(limit);
    final SchemaMetadata schema =
        new SchemaMetadata().setFields(new SchemaFieldArray(new SchemaField().setFieldPath("id")));
    when(entityService.getLatestAspectsForUrn(any(), eq(URN), any(), anyBoolean()))
        .thenReturn(Map.of("schemaMetadata", schema));
    when(entityService.exists(any(), eq(Set.of(COLUMN)), eq(true))).thenReturn(Set.of(COLUMN));
    when(entityService.captureDeleteCeiling(any(), eq(COLUMN)))
        .thenReturn(Optional.of(COLUMN_CAPTURED));
    when(entityService.deleteUrn(any(), eq(COLUMN), any(DeleteCeiling.class)))
        .thenReturn(keyDeleted(COLUMN, 1));
  }

  /** The dataset's schema names the columns, so it goes last and a stopped delete can be rerun. */
  @Test
  public void everyEntityDeleteRemovesTheColumnsBeforeTheDataset() {
    final List<Consumer<HardDeleteService>> deletes =
        List.of(
            service -> service.deleteEntity(opContext, URN),
            service -> service.deleteReferencesThenEntity(opContext, URN, Supplier::get),
            service ->
                service.deleteEntityAndTimeseries(opContext, opContext, URN, ASPECTS, START, END));
    for (Consumer<HardDeleteService> delete : deletes) {
      setup();
      storeColumn(LIMIT);

      delete.accept(service(true, null));

      final InOrder inOrder = inOrder(entityService);
      inOrder.verify(entityService).deleteUrn(any(), eq(COLUMN), eq(COLUMN_CAPTURED));
      inOrder.verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    }
  }

  @Test
  public void aColumnCreatedDuringReferenceCleanupIsDeletedToo() {
    storeColumn(LIMIT);
    when(entityService.exists(any(), eq(Set.of(COLUMN)), eq(true))).thenReturn(Set.of());
    doAnswer(
            inv -> {
              when(entityService.exists(any(), eq(Set.of(COLUMN)), eq(true)))
                  .thenReturn(Set.of(COLUMN));
              return null;
            })
        .when(deleteEntityService)
        .deleteGraphReferences(any(), eq(URN));

    service(true, null).deleteReferencesThenEntity(opContext, URN, Supplier::get);

    verify(entityService).deleteUrn(any(), eq(COLUMN), eq(COLUMN_CAPTURED));
  }

  @DataProvider
  public Object[] reliableHardDelete() {
    return new Object[] {false, true};
  }

  @Test(dataProvider = "reliableHardDelete")
  public void aColumnThatCannotBeDeletedLeavesTheDataset(final boolean reliable) {
    storeColumn(LIMIT);
    final IllegalStateException failure = new IllegalStateException("storage down");
    when(entityService.deleteUrn(any(), eq(COLUMN), any(DeleteCeiling.class))).thenThrow(failure);
    when(entityService.deleteUrn(any(), eq(COLUMN))).thenThrow(failure);

    expectThrows(
        IllegalStateException.class, () -> service(reliable, null).deleteEntity(opContext, URN));

    verify(entityService, never()).deleteUrn(any(), eq(URN), any(DeleteCeiling.class));
    verify(entityService, never()).deleteUrn(any(), eq(URN));
  }

  @Test
  public void aRefusedDeleteLeavesTheColumns() {
    storeColumn(LIMIT);
    doThrow(new IllegalArgumentException("refused"))
        .when(entityService)
        .validateKeyDelete(any(), eq(URN));

    expectThrows(
        IllegalArgumentException.class, () -> service(true, null).deleteEntity(opContext, URN));

    verifyNoDelete();
  }

  /** The columns now belong to a dataset this delete never saw. */
  @Test
  public void theColumnsOfADatasetCreatedAgainSinceTheRequestStay() {
    storeColumn(LIMIT);
    when(entityService.captureDeleteCeiling(any(), eq(URN)))
        .thenReturn(
            Optional.of(CAPTURED), Optional.of(new DeleteCeiling(Map.of("datasetKey", 1L), 99L)));

    service(true, null).deleteEntity(opContext, URN);

    verify(entityService, never()).deleteUrn(any(), eq(COLUMN), any(DeleteCeiling.class));
  }

  /** Nothing could find a column that is left behind, so the dependents' limit is not for them. */
  @Test
  public void columnsAreDeletedWhateverTheLimitOnDependents() {
    for (GraphReferenceOverLimit mode : GraphReferenceOverLimit.values()) {
      setup();
      storeColumn(0);

      service(true, null, LIMIT, mode).deleteEntity(opContext, URN);

      verify(entityService).deleteUrn(any(), eq(COLUMN), eq(COLUMN_CAPTURED));
      verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
    }
  }

  @Test
  public void columnsStayWhenColumnDeletesAreOff() {
    storeColumn(LIMIT);
    when(deleteEntityService.isDeleteColumnsEnabled()).thenReturn(false);

    service(true, null).deleteEntity(opContext, URN);

    verify(entityService, never()).deleteUrn(any(), eq(COLUMN), any(DeleteCeiling.class));
    verify(entityService).deleteUrn(any(), eq(URN), eq(CAPTURED));
  }

  @Test
  public void columnsDoNotDependOnTheDependentsSwitch() {
    storeColumn(LIMIT);
    when(deleteEntityService.isDeleteDependentsEnabled()).thenReturn(false);

    service(true, null).deleteEntity(opContext, URN);

    verify(entityService).deleteUrn(any(), eq(COLUMN), eq(COLUMN_CAPTURED));
  }

  @Test
  public void aMalformedSchemaDoesNotBlockTheDelete() {
    final SchemaMetadata malformed =
        new SchemaMetadata(
            new DataMap(
                Map.of("fields", new DataList(List.of(new DataMap(Map.of("fieldPath", 5)))))));
    storeColumn(LIMIT);
    when(entityService.getLatestAspectsForUrn(any(), eq(URN), any(), anyBoolean()))
        .thenReturn(Map.of("schemaMetadata", malformed))
        .thenThrow(new ModelConversionException("not a schema"));

    service(true, null).deleteEntity(opContext, URN);
    service(true, null).deleteEntity(opContext, URN);

    verify(entityService, times(2)).deleteUrn(any(), eq(URN), eq(CAPTURED));
  }

  @Test
  public void aSchemaThatStorageCannotReadBlocksTheDelete() {
    storeColumn(LIMIT);
    when(entityService.getLatestAspectsForUrn(any(), eq(URN), any(), anyBoolean()))
        .thenThrow(new IllegalStateException("storage down"));

    expectThrows(
        IllegalStateException.class, () -> service(true, null).deleteEntity(opContext, URN));

    verifyNoDelete();
  }

  private HardDeleteService service(
      final boolean reliableHardDelete, final HardDeleteDispatcher hardDeleteDispatcher) {
    return service(reliableHardDelete, hardDeleteDispatcher, LIMIT, GraphReferenceOverLimit.SKIP);
  }

  private HardDeleteService service(
      final boolean reliableHardDelete,
      final HardDeleteDispatcher hardDeleteDispatcher,
      final int graphReferenceCleanupLimit,
      final GraphReferenceOverLimit overLimit) {
    return new HardDeleteService(
        entityService,
        deleteEntityService,
        timeseriesAspectService,
        new ReliableHardDelete(entityService, reliableHardDelete),
        hardDeleteDispatcher,
        graphReferenceCleanupLimit,
        overLimit,
        List::of);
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

  private static double skipped(final SimpleMeterRegistry registry) {
    return registry
        .counter(HardDeleteService.GRAPH_REFERENCES_SKIPPED_METRIC, "reason", "over_limit")
        .count();
  }

  private void stubTimeseriesCount(final String aspect, final long count) {
    when(timeseriesAspectService.countByFilter(
            any(), eq("dataset"), eq(aspect), eq(windowFilter())))
        .thenReturn(count);
  }

  private void verifyNoDelete() {
    verify(entityService, never()).deleteUrn(any(), any());
    verify(entityService, never()).deleteUrn(any(), any(), any(DeleteCeiling.class));
  }

  private static Filter windowFilter() {
    return QueryUtils.getFilterFromCriteria(
        List.of(
            CriterionUtils.buildCriterion("urn", Condition.EQUAL, URN.toString()),
            CriterionUtils.buildCriterion(
                "timestampMillis", Condition.GREATER_THAN_OR_EQUAL_TO, String.valueOf(START)),
            CriterionUtils.buildCriterion(
                "timestampMillis", Condition.LESS_THAN_OR_EQUAL_TO, String.valueOf(END))));
  }

  /** The key was deleted: the entity is gone. */
  private static RollbackRunResult keyDeleted(final Urn urn, final int rows) {
    return new RollbackRunResult(
        List.of(),
        rows,
        List.of(
            new RollbackResult(
                urn, "dataset", "datasetKey", null, null, null, null, ChangeType.DELETE, true, 0)));
  }

  /** Only a non-key aspect was deleted: the entity stays. */
  private static RollbackRunResult aspectDeleted(final Urn urn) {
    return new RollbackRunResult(
        List.of(),
        0,
        List.of(
            new RollbackResult(
                urn,
                "dataset",
                "datasetProperties",
                null,
                null,
                null,
                null,
                ChangeType.DELETE,
                false,
                0)));
  }
}
