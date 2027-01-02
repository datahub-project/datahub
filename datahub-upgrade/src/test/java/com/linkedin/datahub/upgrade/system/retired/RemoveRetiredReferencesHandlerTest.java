package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.Status;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.entity.RetiredReferenceRemover.Outcome;
import com.linkedin.metadata.entity.RetiredReferenceRemover.Result;
import com.linkedin.metadata.entity.RollbackResult;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RemoveRetiredReferencesHandlerTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone OLD_THING =
      RetiredTombstone.ofEntityType("oldThing", false);
  private static final long DECIDED_VERSION = 3L;

  // Writers append from several threads.
  private final List<String> writes = Collections.synchronizedList(new ArrayList<>());
  private final List<Long> sleeps = Collections.synchronizedList(new ArrayList<>());
  private final Map<String, Result> results = new HashMap<>();
  private final AtomicLong now = new AtomicLong();
  private RolloutFinishedCheck rollout;
  private EntityService<?> entityService;
  private RetiredRecordDeleter entityDeleter;
  private int writers;

  @BeforeMethod
  public void setup() {
    writes.clear();
    sleeps.clear();
    results.clear();
    now.set(0);
    writers = 1;
    rollout = mock(RolloutFinishedCheck.class);
    when(rollout.recheck(any())).thenReturn(Optional.empty());
    doCallRealMethod().when(rollout).requireStillFinished(any());
    entityService = mock(EntityService.class);
    when(entityService.deleteAspect(any(), any(), any(), any(), eq(true)))
        .thenReturn(Optional.of(mock(RollbackResult.class)));
    entityDeleter = mock(RetiredRecordDeleter.class);
  }

  @Test
  public void testRemovesEachReferringAspectOnceThroughTheWriter() {
    FakePlace place =
        new FakePlace("relationships")
            .page(edit("urn:li:dataset:a", "ownership"), edit("urn:li:chart:b", "chartInfo"))
            .page(edit("urn:li:dataset:c", "ownership"));
    RetiredTombstoneRun run = run(false);

    handler(List.of(place), writer()).handle(run);

    assertEquals(
        writes,
        List.of(
            "urn:li:dataset:a ownership",
            "urn:li:chart:b chartInfo",
            "urn:li:dataset:c ownership"));
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.relationships.deleted"), "3");
    assertEquals(report.get("count.relationships.failed"), "0");
    assertEquals(report.get("count.relationships.skipped"), "0");
    assertEquals(report.get("relationships.nothingToRemove"), "0");
    assertFalse(report.containsKey("relationships.removeError"));
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(report);
  }

  @Test
  public void testEveryWriterOutcomeIsCountedAndTheHandlerCarriesOn() {
    results.put("urn:li:dataset:gone ownership", new Result(Outcome.NOTHING_TO_REMOVE, 0, null));
    results.put("urn:li:dataset:busy ownership", new Result(Outcome.GAVE_UP, 5, null));
    results.put(
        "urn:li:dataset:invalid ownership", new Result(Outcome.REJECTED, 0, "owner type unknown"));
    results.put("urn:li:dataset:back ownership", new Result(Outcome.STILL_PRESENT, 1, null));
    results.put("urn:li:dataset:ok ownership", new Result(Outcome.REMOVED, 2, null));
    FakePlace place =
        new FakePlace("relationships")
            .page(
                edit("urn:li:dataset:gone", "ownership"),
                edit("urn:li:dataset:busy", "ownership"),
                edit("urn:li:dataset:invalid", "ownership"),
                edit("urn:li:dataset:back", "ownership"),
                edit("urn:li:dataset:throws", "ownership"),
                edit("urn:li:dataset:ok", "ownership"));
    RetiredTombstoneRun run = run(false);

    handler(List.of(place), writer()).handle(run);

    assertEquals(writes.size(), 6);
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.relationships.deleted"), "1");
    assertEquals(report.get("count.relationships.failed"), "4");
    assertEquals(report.get("relationships.nothingToRemove"), "1");
    assertEquals(report.get("relationships.conflicts"), "8");
    assertEquals(report.get("relationships.removeError"), "urn:li:dataset:busy ownership: GAVE_UP");
  }

  @Test
  public void testARejectionKeepsItsReason() {
    results.put(
        "urn:li:dataset:invalid ownership", new Result(Outcome.REJECTED, 0, "owner type unknown"));
    RetiredTombstoneRun run = run(false);

    handler(
            List.of(
                new FakePlace("relationships").page(edit("urn:li:dataset:invalid", "ownership"))),
            writer())
        .handle(run);

    assertEquals(
        run.getReport().get("relationships.removeError"),
        "urn:li:dataset:invalid ownership: REJECTED: owner type unknown");
  }

  @Test
  public void testAReferenceToLeaveIsReportedAndNotWritten() {
    FakePlace place =
        new FakePlace("relationships")
            .page(
                new Referrer(
                    ref("urn:li:dataset:a", "ownership"),
                    List.of("ownership.owners.owner"),
                    List.of("/owners/*/owner"),
                    Removal.LEAVE,
                    "changed since the check",
                    null));
    RetiredTombstoneRun run = run(false);

    handler(List.of(place), writer()).handle(run);

    assertTrue(writes.isEmpty());
    assertEquals(run.getReport().get("count.relationships.skipped"), "1");
    assertEquals(run.getReport().get("count.relationships.deleted"), "0");
  }

  @Test
  public void testCandidatesWithNothingLeftAreCountedButNotWritten() {
    FakePlace place = new FakePlace("relationships");
    place.candidatePages.add(List.of(ref("urn:li:dataset:a", "ownership")));
    RetiredTombstoneRun run = run(false);

    handler(List.of(place), writer()).handle(run);

    assertTrue(writes.isEmpty());
    assertEquals(run.getReport().get("relationships.nothingToRemove"), "1");
  }

  @Test
  public void testWithoutAWriterNothingHappens() {
    FakePlace place = new FakePlace("relationships").page(edit("urn:li:dataset:a", "ownership"));
    RetiredTombstoneRun run = run(false);
    RemoveRetiredReferencesHandler handler = handler(List.of(place), null);

    handler.handle(run);

    assertFalse(handler.removes());
    assertEquals(place.calls.get(), 0);
    assertTrue(run.getReport().isEmpty());
    verify(rollout, never()).recheck(any());
  }

  @Test
  public void testAnAspectTombstoneIsLeftAlone() {
    FakePlace place = new FakePlace("relationships").page(edit("urn:li:dataset:a", "ownership"));
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-1",
            RetiredTombstone.ofAspect("dataset", "old", List.of(), List.of()),
            false,
            Map.of(),
            () -> true);

    handler(List.of(place), writer()).handle(run);

    assertEquals(place.calls.get(), 0);
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testPausesBetweenWritesOnly() {
    FakePlace place =
        new FakePlace("relationships")
            .page(edit("urn:li:dataset:a", "ownership"), edit("urn:li:dataset:b", "ownership"))
            .page(edit("urn:li:dataset:c", "ownership"));

    handler(List.of(place), writer(), 250).handle(run(false));

    assertEquals(sleeps, List.of(250L, 250L));
  }

  @Test
  public void testRechecksTheRolloutBeforeTheFirstWrite() {
    when(rollout.recheck(any())).thenReturn(Optional.of("a new rollout started"));
    FakePlace place = new FakePlace("relationships").page(edit("urn:li:dataset:a", "ownership"));

    RetiredTombstoneSkippedException e =
        expectThrows(
            RetiredTombstoneSkippedException.class,
            () -> handler(List.of(place), writer()).handle(run(false)));

    assertTrue(e.getMessage().contains("a new rollout started"));
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testRenewsTheLockBetweenPlacesAndOnceDueBetweenReferrers() {
    AtomicInteger renewals = new AtomicInteger();
    FakePlace first =
        new FakePlace("relationships")
            .page(edit("urn:li:dataset:a", "ownership"), edit("urn:li:dataset:b", "ownership"));
    FakePlace second = new FakePlace("urnFields").page(edit("urn:li:dataset:c", "browsePathsV2"));
    // Each write takes as long as the renewal interval.
    first.onEdit = () -> now.addAndGet(RetiredWriterPool.LOCK_RENEW_INTERVAL_MS);
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-1",
            OLD_THING,
            false,
            Map.of(),
            () -> {
              renewals.incrementAndGet();
              return true;
            });

    handler(List.of(first, second), writer()).handle(run);

    // Before b, once a's write took the interval; before the second place.
    assertEquals(renewals.get(), 2);
  }

  @Test
  public void testStopsWhenTheLockIsLost() {
    FakePlace place =
        new FakePlace("relationships")
            .page(edit("urn:li:dataset:a", "ownership"), edit("urn:li:dataset:b", "ownership"));
    place.onEdit = () -> now.addAndGet(RetiredWriterPool.LOCK_RENEW_INTERVAL_MS);
    BooleanSupplier lost = () -> false;
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(OP_CONTEXT, "run-1", OLD_THING, false, Map.of(), lost);

    expectThrows(
        RetiredEntitiesLockLostException.class,
        () -> handler(List.of(place), writer()).handle(run));

    assertEquals(writes, List.of("urn:li:dataset:a ownership"));
    assertEquals(run.getReport().get("count.relationships.deleted"), "1");
  }

  @Test
  public void testACascadeDeletesTheReferringAspectOrEntity() throws Exception {
    FakePlace place =
        new FakePlace("relationships")
            .page(
                referrer("urn:li:dataset:a", "container", Removal.DELETE_ASPECT),
                referrer(
                    "urn:li:dataJob:(urn:li:oldThing:f,j)", "dataJobKey", Removal.DELETE_ENTITY),
                edit("urn:li:dataset:b", "ownership"));
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-1",
            RetiredTombstone.ofEntityType("oldThing", true),
            false,
            Map.of(),
            () -> true);

    handler(List.of(place), writer(), 100).handle(run);

    // Only while the aspect is still at the version the place decided on.
    verify(entityService)
        .deleteAspect(
            any(),
            eq("urn:li:dataset:a"),
            eq("container"),
            eq(Map.of(EntityService.DELETE_CONDITION_MAX_VERSION, String.valueOf(DECIDED_VERSION))),
            eq(true));
    // The entity's key holds the type's urn, which the entity service refuses once the type is
    // gone from the registry, so the entity is deleted from each store by its urn.
    verify(entityDeleter)
        .delete(any(), eq(UrnUtils.getUrn("urn:li:dataJob:(urn:li:oldThing:f,j)")));
    verify(entityService, never()).deleteUrn(any(), any());
    assertEquals(writes, List.of("urn:li:dataset:b ownership"));
    // Deletes are throttled and rechecked like writes.
    assertEquals(sleeps, List.of(100L, 100L));
    verify(rollout).recheck(any());
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.relationships.deleted"), "3");
    assertEquals(report.get("relationships.deletedAspects"), "1");
    assertEquals(report.get("relationships.deletedEntities"), "1");
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(report);
  }

  @Test
  public void testACascadeThatFindsNothingOrFailsIsCounted() throws Exception {
    when(entityService.deleteAspect(any(), eq("urn:li:dataset:gone"), any(), any(), eq(true)))
        .thenReturn(Optional.empty());
    doThrow(new Exception("DB is down")).when(entityDeleter).delete(any(), any());
    FakePlace place =
        new FakePlace("relationships")
            .page(
                referrer("urn:li:dataset:gone", "container", Removal.DELETE_ASPECT),
                referrer(
                    "urn:li:dataJob:(urn:li:oldThing:f,j)", "dataJobKey", Removal.DELETE_ENTITY));
    RetiredTombstoneRun run = run(false);

    handler(List.of(place), writer()).handle(run);

    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.relationships.deleted"), "0");
    assertEquals(report.get("count.relationships.failed"), "1");
    assertEquals(report.get("relationships.nothingToRemove"), "1");
    assertTrue(report.get("relationships.removeError").startsWith("urn:li:dataJob:"));
    assertEquals(pending(report), List.of("urn:li:dataJob:(urn:li:oldThing:f,j) dataJobKey"));
  }

  @Test
  public void testAnAspectWrittenSinceThePlaceReadItIsLeftPending() {
    // The bounded delete matches nothing, yet the aspect is still stored: it was written since.
    when(entityService.deleteAspect(any(), eq("urn:li:dataset:changed"), any(), any(), eq(true)))
        .thenReturn(Optional.empty());
    when(entityService.getLatestSystemAspect(
            any(), eq(UrnUtils.getUrn("urn:li:dataset:changed")), eq("container")))
        .thenReturn(Optional.of(mock(SystemAspect.class)));
    FakePlace place =
        new FakePlace("relationships")
            .page(referrer("urn:li:dataset:changed", "container", Removal.DELETE_ASPECT));
    RetiredTombstoneRun run = run(false);

    handler(List.of(place), writer()).handle(run);

    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.relationships.deleted"), "0");
    assertEquals(report.get("count.relationships.failed"), "1");
    assertEquals(report.get("relationships.conflicts"), "1");
    assertEquals(report.get("relationships.deletedAspects"), "0");
    assertEquals(pending(report), List.of("urn:li:dataset:changed container"));
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(report);
  }

  @Test
  public void testAnAspectWhoseOlderVersionIsNowTheLatestIsLeftPending() {
    RollbackResult restored = mock(RollbackResult.class);
    when(restored.getNewValue()).thenReturn(new Status());
    when(entityService.deleteAspect(any(), eq("urn:li:dataset:older"), any(), any(), eq(true)))
        .thenReturn(Optional.of(restored));
    when(entityService.getLatestSystemAspect(
            any(), eq(UrnUtils.getUrn("urn:li:dataset:older")), eq("container")))
        .thenReturn(Optional.of(mock(SystemAspect.class)));
    FakePlace place =
        new FakePlace("relationships")
            .page(referrer("urn:li:dataset:older", "container", Removal.DELETE_ASPECT));
    RetiredTombstoneRun run = run(false);

    handler(List.of(place), writer()).handle(run);

    Map<String, String> report = run.getReport();
    assertEquals(report.get("relationships.deletedAspects"), "0");
    assertEquals(report.get("relationships.conflicts"), "1");
    assertEquals(pending(report), List.of("urn:li:dataset:older container"));
  }

  @Test
  public void testAPlaceThatCannotBeReadFailsTheTombstoneButKeepsItsCounts() {
    FakePlace place = new FakePlace("relationships").page(edit("urn:li:dataset:a", "ownership"));
    place.failAfterPages = 1;
    RetiredTombstoneRun run = run(false);

    expectThrows(IllegalStateException.class, () -> handler(List.of(place), writer()).handle(run));

    assertEquals(run.getReport().get("count.relationships.deleted"), "1");
  }

  @Test
  public void testPendingReferrersFromTheLastRunGoFirstAndTheOnesNotRemovedAreSaved() {
    results.put("urn:li:dataset:p2 ownership", new Result(Outcome.GAVE_UP, 0, null));
    results.put("urn:li:dataset:new ownership", new Result(Outcome.STILL_PRESENT, 0, null));
    FakePlace place =
        new FakePlace("relationships")
            .known(edit("urn:li:dataset:p1", "ownership"), edit("urn:li:dataset:p2", "ownership"))
            // p1 still has its edge: it isn't written twice.
            .page(edit("urn:li:dataset:p1", "ownership"), edit("urn:li:dataset:new", "ownership"))
            .page(
                new Referrer(
                    ref("urn:li:dataset:changed", "ownership"),
                    List.of("ownership.owners.owner"),
                    List.of("/owners/*/owner"),
                    Removal.LEAVE,
                    "changed since the check",
                    null));
    // p3 no longer holds the type's urns.
    RetiredTombstoneRun run =
        runWithPending(
            "urn:li:dataset:p1 ownership",
            "urn:li:dataset:p2 ownership",
            "urn:li:dataset:p3 ownership");

    handler(List.of(place), writer()).handle(run);

    assertEquals(
        writes,
        List.of(
            "urn:li:dataset:p1 ownership",
            "urn:li:dataset:p2 ownership",
            "urn:li:dataset:new ownership"));
    assertEquals(
        pending(run.getReport()),
        // The referrer the place leaves is only counted as skipped.
        List.of("urn:li:dataset:p2 ownership", "urn:li:dataset:new ownership"));
    assertTrue(run.hasPending());
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.relationships.deleted"), "1");
    assertEquals(report.get("count.relationships.failed"), "2");
    assertEquals(report.get("count.relationships.skipped"), "1");
    assertEquals(report.get("relationships.nothingToRemove"), "1");
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(report);
  }

  @Test
  public void testAReferrerPassedOnTwoPagesIsHandledAndCountedOnce() {
    results.put("urn:li:dataset:busy ownership", new Result(Outcome.GAVE_UP, 0, null));
    // A place may pass an aspect again on a later page, such as a source whose edges span two.
    FakePlace place =
        new FakePlace("relationships")
            .page(edit("urn:li:dataset:a", "ownership"), edit("urn:li:dataset:busy", "ownership"))
            .page(edit("urn:li:dataset:a", "ownership"), edit("urn:li:dataset:busy", "ownership"));
    RetiredTombstoneRun run = run(false);

    handler(List.of(place), writer()).handle(run);

    assertEquals(writes, List.of("urn:li:dataset:a ownership", "urn:li:dataset:busy ownership"));
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.relationships.deleted"), "1");
    assertEquals(report.get("count.relationships.failed"), "1");
    assertEquals(report.get("relationships.nothingToRemove"), "0");
    assertEquals(pending(report), List.of("urn:li:dataset:busy ownership"));

    RetiredTombstoneRun reportOnly = run(true);
    handler(List.of(place), writer()).handle(reportOnly);
    assertEquals(reportOnly.getReport().get("relationships.wouldRemove"), "2");
  }

  @Test
  public void testRenewsTheLockBetweenPagesOfPendingReferrers() {
    FakePlace place = new FakePlace("relationships");
    Map<String, String> previous = new LinkedHashMap<>();
    for (int i = 0; i <= RetiredPaging.PAGE_SIZE; i++) {
      String urn = "urn:li:dataset:p" + i;
      place.known(edit(urn, "ownership"));
      previous.put(RetiredRecordKeys.pending("relationships", i), urn + " ownership");
    }
    AtomicInteger renewals = new AtomicInteger();
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-2",
            OLD_THING,
            false,
            previous,
            () -> {
              renewals.incrementAndGet();
              return true;
            });

    handler(List.of(place), writer()).handle(run);

    assertEquals(writes.size(), RetiredPaging.PAGE_SIZE + 1);
    // Once, between the two pages: the clock doesn't move, so the writers never renew it.
    assertEquals(renewals.get(), 1);
  }

  @Test
  public void testRemovingEveryPendingReferrerClearsThem() {
    FakePlace place = new FakePlace("relationships").known(edit("urn:li:dataset:p1", "ownership"));
    RetiredTombstoneRun run = runWithPending("urn:li:dataset:p1 ownership");
    assertTrue(run.hasPending());

    handler(List.of(place), writer()).handle(run);

    assertEquals(writes, List.of("urn:li:dataset:p1 ownership"));
    assertFalse(run.hasPending());
    assertTrue(pending(run.getReport()).isEmpty());
  }

  @Test
  public void testAFailureKeepsThePendingReferrersNotYetHandled() {
    when(rollout.recheck(any())).thenReturn(Optional.of("a new rollout started"));
    FakePlace place =
        new FakePlace("relationships")
            .known(edit("urn:li:dataset:p1", "ownership"), edit("urn:li:dataset:p2", "ownership"));
    RetiredTombstoneRun run =
        runWithPending(
            "not a referrer", "urn:li:dataset:p1 ownership", "urn:li:dataset:p2 ownership");

    expectThrows(
        RetiredTombstoneSkippedException.class,
        () -> handler(List.of(place), writer()).handle(run));

    assertTrue(writes.isEmpty());
    assertEquals(
        pending(run.getReport()),
        List.of("not a referrer", "urn:li:dataset:p1 ownership", "urn:li:dataset:p2 ownership"));
  }

  @Test
  public void testStopsBeforeTheTypesDataWhenMoreWouldBeLeftThanTheRecordKeeps() {
    FakePlace place = new FakePlace("relationships");
    Referrer[] left = new Referrer[RetiredRecordKeys.MAX_PENDING + 1];
    for (int i = 0; i < left.length; i++) {
      left[i] = edit("urn:li:dataset:d" + i, "ownership");
      results.put("urn:li:dataset:d" + i + " ownership", new Result(Outcome.GAVE_UP, 0, null));
    }
    place.page(left);
    RetiredTombstoneRun run = run(false);

    IllegalStateException e =
        expectThrows(
            IllegalStateException.class, () -> handler(List.of(place), writer()).handle(run));

    assertTrue(e.getMessage().contains("relationships"));
    List<String> pending = pending(run.getReport());
    assertEquals(pending.size(), RetiredRecordKeys.MAX_PENDING);
    assertEquals(pending.get(0), "urn:li:dataset:d0 ownership");
    assertEquals(run.getReport().get("count.relationships.failed"), "1001");
  }

  @Test
  public void testWithoutAWriterThePendingReferrersStayInTheRecord() {
    FakePlace place = new FakePlace("relationships").known(edit("urn:li:dataset:p1", "ownership"));
    RetiredTombstoneRun run = runWithPending("urn:li:dataset:p1 ownership");

    handler(List.of(place), null).handle(run);

    assertTrue(writes.isEmpty());
    assertEquals(pending(run.getReport()), List.of("urn:li:dataset:p1 ownership"));
  }

  @Test
  public void testReportOnlyCountsWhatItWouldDoAndWritesNothing() throws Exception {
    FakePlace place =
        new FakePlace("relationships")
            .known(edit("urn:li:dataset:p1", "ownership"))
            .page(
                edit("urn:li:dataset:a", "ownership"),
                referrer("urn:li:dataset:b", "container", Removal.DELETE_ASPECT),
                referrer(
                    "urn:li:dataJob:(urn:li:oldThing:f,j)", "dataJobKey", Removal.DELETE_ENTITY))
            .page(
                referrer("urn:li:dataset:d", "ownership", Removal.LEAVE),
                // p1 is pending: it isn't counted twice.
                edit("urn:li:dataset:p1", "ownership"));
    place.candidatePages.add(List.of(ref("urn:li:dataset:gone", "ownership")));
    Map<String, String> previous = new LinkedHashMap<>();
    previous.put("relationships.pending.0", "urn:li:dataset:p1 ownership");
    previous.put("relationships.pending.1", "not a referrer");
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-2",
            RetiredTombstone.ofEntityType("oldThing", true),
            true,
            previous,
            () -> true);

    handler(List.of(place), writer(), 100).handle(run);

    assertTrue(writes.isEmpty());
    assertTrue(sleeps.isEmpty());
    verify(entityService, never()).deleteAspect(any(), any(), any(), any(), eq(true));
    verify(entityDeleter, never()).delete(any(), any());
    verify(rollout, never()).recheck(any());
    assertEquals(
        run.getReport(),
        Map.of(
            "relationships.wouldRemove", "2",
            "relationships.wouldDeleteAspect", "1",
            "relationships.wouldDeleteEntity", "1",
            "relationships.wouldLeave", "2",
            "relationships.nothingToRemove", "1"));
  }

  @Test
  public void testReportOnlyWithoutAWriterRecordsNothing() {
    FakePlace place = new FakePlace("relationships").page(edit("urn:li:dataset:a", "ownership"));
    RetiredTombstoneRun run = run(true);

    handler(List.of(place), null).handle(run);

    assertEquals(place.calls.get(), 0);
    assertTrue(run.getReport().isEmpty());
  }

  @Test
  public void testReportOnlyRenewsTheLockBetweenPlaces() {
    AtomicInteger renewals = new AtomicInteger();
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-1",
            OLD_THING,
            true,
            Map.of(),
            () -> {
              renewals.incrementAndGet();
              return true;
            });

    handler(
            List.of(
                new FakePlace("relationships").page(edit("urn:li:dataset:a", "ownership")),
                new FakePlace("urnFields").page(edit("urn:li:dataset:b", "browsePathsV2"))),
            writer())
        .handle(run);

    assertEquals(renewals.get(), 1);
    assertEquals(run.getReport().get("urnFields.wouldRemove"), "1");
  }

  @Test
  public void testParallelWritersRecordWhatOneWriterRecords() {
    Map<String, String> serial = reportOfAMixedRun(1);
    List<String> serialWrites = sorted(writes);

    for (int attempt = 0; attempt < 20; attempt++) {
      assertEquals(reportOfAMixedRun(4), serial);
      assertEquals(sorted(writes), serialWrites);
    }
    assertEquals(serial.get("count.relationships.deleted"), "5");
    assertEquals(serial.get("count.relationships.failed"), "5");
    assertEquals(serial.get("relationships.removeError"), "urn:li:dataset:p2 ownership: GAVE_UP");
  }

  /**
   * Every kind of outcome, pending referrers from the last run, references to leave and cascades,
   * across two pages, with {@code writerCount} writers.
   */
  private Map<String, String> reportOfAMixedRun(int writerCount) {
    writers = writerCount;
    writes.clear();
    results.clear();
    results.put("urn:li:dataset:p2 ownership", new Result(Outcome.GAVE_UP, 0, null));
    results.put("urn:li:dataset:new ownership", new Result(Outcome.STILL_PRESENT, 1, null));
    results.put("urn:li:dataset:busy ownership", new Result(Outcome.GAVE_UP, 3, null));
    results.put(
        "urn:li:dataset:invalid ownership", new Result(Outcome.REJECTED, 0, "owner type unknown"));
    results.put("urn:li:dataset:gone ownership", new Result(Outcome.NOTHING_TO_REMOVE, 0, null));
    FakePlace place =
        new FakePlace("relationships")
            .known(edit("urn:li:dataset:p1", "ownership"), edit("urn:li:dataset:p2", "ownership"))
            .page(
                edit("urn:li:dataset:p1", "ownership"),
                edit("urn:li:dataset:new", "ownership"),
                edit("urn:li:dataset:busy", "ownership"),
                edit("urn:li:dataset:throws", "ownership"),
                referrer("urn:li:dataset:c", "container", Removal.DELETE_ASPECT),
                referrer(
                    "urn:li:dataJob:(urn:li:oldThing:f,j)", "dataJobKey", Removal.DELETE_ENTITY))
            .page(
                edit("urn:li:dataset:ok1", "ownership"),
                referrer("urn:li:dataset:left", "ownership", Removal.LEAVE),
                edit("urn:li:dataset:invalid", "ownership"),
                edit("urn:li:dataset:gone", "ownership"),
                edit("urn:li:dataset:ok2", "ownership"));
    Map<String, String> previous = new LinkedHashMap<>();
    previous.put(RetiredRecordKeys.pending("relationships", 0), "urn:li:dataset:p1 ownership");
    previous.put(RetiredRecordKeys.pending("relationships", 1), "urn:li:dataset:p2 ownership");
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-2",
            RetiredTombstone.ofEntityType("oldThing", true),
            false,
            previous,
            () -> true);

    handler(List.of(place), writer()).handle(run);

    return run.getReport();
  }

  private static List<String> sorted(List<String> values) {
    synchronized (values) {
      return values.stream().sorted().toList();
    }
  }

  private RemoveRetiredReferencesHandler handler(
      List<RetiredReferencePlace> places, @Nullable RetiredReferenceRemover writer) {
    return handler(places, writer, 0);
  }

  private RemoveRetiredReferencesHandler handler(
      List<RetiredReferencePlace> places,
      @Nullable RetiredReferenceRemover writer,
      long writeDelayMs) {
    return RemoveRetiredReferencesHandler.builder()
        .places(places)
        .writer(writer)
        .entityService(entityService)
        .entityDeleter(entityDeleter)
        .rolloutFinishedCheck(rollout)
        .writeDelayMs(writeDelayMs)
        .writerPool(new RetiredWriterPool(writers, sleeps::add, now::get))
        .build();
  }

  private RetiredReferenceRemover writer() {
    return TestRemovers.of(
        (opContext, urn, aspectName, edit) -> {
          String key = urn + " " + aspectName;
          writes.add(key);
          edit.apply(new Status());
          if (key.contains(":throws ")) {
            throw new IllegalStateException("GMS is down");
          }
          return results.getOrDefault(key, new Result(Outcome.REMOVED, 0, null));
        });
  }

  private static RetiredTombstoneRun run(boolean reportOnly) {
    return new RetiredTombstoneRun(
        OP_CONTEXT, "run-1", OLD_THING, reportOnly, Map.of(), () -> true);
  }

  private static RetiredTombstoneRun runWithPending(String... entries) {
    Map<String, String> previous = new LinkedHashMap<>();
    previous.put("status", "REFERENCES_LEFT");
    for (int i = 0; i < entries.length; i++) {
      previous.put(RetiredRecordKeys.pending("relationships", i), entries[i]);
    }
    return new RetiredTombstoneRun(OP_CONTEXT, "run-2", OLD_THING, false, previous, () -> true);
  }

  /** The relationships place's pending entries in the report, in index order. */
  static List<String> pending(Map<String, String> report) {
    List<String> entries = new ArrayList<>();
    for (int i = 0; report.containsKey("relationships.pending." + i); i++) {
      entries.add(report.get("relationships.pending." + i));
    }
    return entries;
  }

  private static AspectRef ref(String urn, String aspect) {
    return new AspectRef(UrnUtils.getUrn(urn), aspect);
  }

  private static Referrer referrer(String urn, String aspect, Removal removal) {
    return new Referrer(
        ref(urn, aspect),
        List.of(aspect + ".field"),
        List.of("/field"),
        removal,
        null,
        removal == Removal.DELETE_ASPECT ? DECIDED_VERSION : null);
  }

  private static Referrer edit(String urn, String aspect) {
    return new Referrer(
        ref(urn, aspect), List.of(aspect + ".field"), List.of("/field"), Removal.EDIT, null, null);
  }

  /** Serves fixed pages, and resolves each candidate to the referrer given for it. */
  static final class FakePlace implements RetiredReferencePlace {
    private final String id;
    final List<List<AspectRef>> candidatePages = new ArrayList<>();
    final Map<AspectRef, Referrer> referrers = new LinkedHashMap<>();
    final AtomicInteger calls = new AtomicInteger();
    int failAfterPages = -1;
    Runnable onEdit = () -> {};

    FakePlace(String id) {
      this.id = id;
    }

    /** Resolves these referrers without serving them as candidates. */
    FakePlace known(Referrer... known) {
      for (Referrer referrer : known) {
        referrers.put(referrer.aspect(), referrer);
      }
      return this;
    }

    FakePlace page(Referrer... page) {
      List<AspectRef> candidates = new ArrayList<>();
      for (Referrer referrer : page) {
        candidates.add(referrer.aspect());
        referrers.put(referrer.aspect(), referrer);
      }
      candidatePages.add(candidates);
      return this;
    }

    @Override
    public String id() {
      return id;
    }

    @Override
    public List<CoveredField> coveredFields() {
      return List.of();
    }

    @Override
    public void forEachCandidatePage(RetiredTombstoneRun run, Consumer<List<AspectRef>> consumer) {
      calls.incrementAndGet();
      int served = 0;
      for (List<AspectRef> page : candidatePages) {
        consumer.accept(page);
        served++;
        if (served == failAfterPages) {
          throw new IllegalStateException("search is down");
        }
      }
    }

    @Override
    public List<Referrer> resolve(RetiredTombstoneRun run, List<AspectRef> candidates) {
      return candidates.stream().map(referrers::get).filter(r -> r != null).toList();
    }

    @Override
    public RetiredReferenceRemover.Edit edit(RetiredTombstoneRun run, Referrer referrer) {
      return stored -> {
        onEdit.run();
        return true;
      };
    }
  }
}
