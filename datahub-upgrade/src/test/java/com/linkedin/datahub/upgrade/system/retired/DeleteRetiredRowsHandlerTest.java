package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DeleteRetiredRowsHandlerTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone FOO = RetiredTombstone.ofEntityType("foo", false);
  private static final RetiredTombstone FOO_OLD_ASPECT =
      RetiredTombstone.ofAspect("foo", "oldAspect", List.of(), List.of());

  private FakeRows rows;
  private List<Long> sleeps;
  private AtomicInteger renewals;
  private AtomicInteger rechecks;
  private Optional<String> recheckResult;

  @BeforeMethod
  public void setup() {
    rows = new FakeRows();
    sleeps = new ArrayList<>();
    renewals = new AtomicInteger();
    rechecks = new AtomicInteger();
    recheckResult = Optional.empty();
    for (int i = 1; i <= 5; i++) {
      rows.add("urn:li:foo:" + i, "fooKey", 1);
      rows.add("urn:li:foo:" + i, "status", 1);
    }
    // The retired aspect on a type whose name starts with the retired one's, and on another type.
    rows.add("urn:li:foobar:1", "foobarKey", 1);
    rows.add("urn:li:foobar:1", "oldAspect", 2);
    rows.add("urn:li:bar:1", "oldAspect", 1);
  }

  /** Adds the retired aspect to three of the five urns, with 6 versions in all. */
  private void addOldAspectRows() {
    rows.add("urn:li:foo:1", "oldAspect", 3);
    rows.add("urn:li:foo:3", "oldAspect", 1);
    rows.add("urn:li:foo:5", "oldAspect", 2);
  }

  @Test
  public void testDeletesEveryBatchOfTheTypeOnly() {
    RetiredTombstoneRun run = run(FOO, false, true);

    handler(2, 50).handle(run);

    assertEquals(rows.urns(), List.of("urn:li:bar:1", "urn:li:foobar:1"));
    assertEquals(
        run.getReport(),
        Map.of(
            "count.rows.found", "10",
            "count.rows.deleted", "10",
            "count.rows.failed", "0",
            "rows.deletedUrns", "5"));
    assertEquals(renewals.get(), 3);
    // A pause before each listing after the first, the last of which finds none left.
    assertEquals(sleeps, List.of(50L, 50L, 50L));
    assertEquals(rechecks.get(), 1);
  }

  @Test
  public void testSecondRunFindsNothing() {
    handler(2, 0).handle(run(FOO, false, true));

    RetiredTombstoneRun second = run(FOO, false, true);
    handler(2, 0).handle(second);

    assertEquals(
        second.getReport(),
        Map.of(
            "count.rows.found", "0",
            "count.rows.deleted", "0",
            "count.rows.failed", "0",
            "rows.deletedUrns", "0"));
    assertEquals(rechecks.get(), 1);
    assertTrue(sleeps.isEmpty());
  }

  @Test
  public void testReportOnlyCountsAndDeletesNothing() {
    RetiredTombstoneRun run = run(FOO, true, true);

    handler(2, 0).handle(run);

    assertEquals(run.getReport(), Map.of("count.rows.found", "10"));
    assertEquals(rows.urns().size(), 7);
    assertEquals(rechecks.get(), 0);
    assertEquals(renewals.get(), 0);
  }

  @Test
  public void testAspectTombstoneDeletesEveryVersionOfThatAspectOfTheTypeOnly() {
    addOldAspectRows();
    RetiredTombstoneRun run = run(FOO_OLD_ASPECT, false, true);

    handler(2, 50).handle(run);

    assertEquals(
        run.getReport(),
        Map.of(
            "count.rows.found", "6",
            "count.rows.deleted", "6",
            "count.rows.failed", "0",
            "rows.deletedUrns", "3"));
    for (int i = 1; i <= 5; i++) {
      assertEquals(rows.aspects("urn:li:foo:" + i), Map.of("fooKey", 1, "status", 1));
    }
    assertEquals(rows.aspects("urn:li:foobar:1"), Map.of("foobarKey", 1, "oldAspect", 2));
    assertEquals(rows.aspects("urn:li:bar:1"), Map.of("oldAspect", 1));
    assertEquals(renewals.get(), 2);
    assertEquals(sleeps, List.of(50L, 50L));
    assertEquals(rechecks.get(), 1);
  }

  @Test
  public void testAspectTombstoneReportOnlyCountsAndDeletesNothing() {
    addOldAspectRows();
    RetiredTombstoneRun run = run(FOO_OLD_ASPECT, true, true);

    handler(2, 0).handle(run);

    assertEquals(run.getReport(), Map.of("count.rows.found", "6"));
    assertEquals(rows.rowCount(), 20);
    assertEquals(rechecks.get(), 0);
    assertEquals(renewals.get(), 0);
  }

  @Test
  public void testAspectTombstoneLostLockStopsBetweenBatches() {
    addOldAspectRows();
    RetiredTombstoneRun run = run(FOO_OLD_ASPECT, false, false);

    expectThrows(RetiredEntitiesLockLostException.class, () -> handler(1, 0).handle(run));

    assertEquals(run.getReport().get("count.rows.deleted"), "3");
    assertEquals(run.getReport().get("rows.deletedUrns"), "1");
    assertFalse(run.getReport().containsKey("count.rows.failed"));
    assertEquals(rows.aspects("urn:li:foo:1"), Map.of("fooKey", 1, "status", 1));
    assertEquals(rows.aspects("urn:li:foo:3").get("oldAspect"), 1);
    assertEquals(rows.aspects("urn:li:foo:5").get("oldAspect"), 2);
    assertEquals(renewals.get(), 1);
  }

  @Test
  public void testRowsWrittenBehindTheListingAreReportedAsFailed() {
    rows.afterFirstDelete = () -> rows.add("urn:li:foo:1", "status", 1);
    RetiredTombstoneRun run = run(FOO, false, true);

    handler(2, 0).handle(run);

    assertEquals(run.getReport().get("count.rows.deleted"), "10");
    assertEquals(run.getReport().get("count.rows.failed"), "1");
    assertEquals(rows.aspects("urn:li:foo:1"), Map.of("status", 1));
  }

  @Test
  public void testStoreSkipReasonLeavesTheTombstoneAlone() {
    rows.skipReason = "no such table";
    RetiredTombstoneRun run = run(FOO_OLD_ASPECT, false, true);

    handler(2, 0).handle(run);

    assertEquals(run.getReport(), Map.of("rows.skipReason", "no such table"));
    assertEquals(rows.rowCount(), 14);
    assertEquals(rows.counts, 0);
    assertEquals(rechecks.get(), 0);
  }

  @Test
  public void testStoreThatCantCountStillDeletes() {
    rows.canCount = false;
    RetiredTombstoneRun run = run(FOO, false, true);

    handler(10, 0).handle(run);

    assertFalse(run.getReport().containsKey("count.rows.found"));
    assertEquals(
        run.getReport().get("rows.notCountedReason"), DeleteRetiredRowsHandler.NOT_COUNTED_REASON);
    assertEquals(run.getReport().get("rows.urnScan"), DeleteRetiredRowsHandler.FULL_TABLE_URN_SCAN);
    assertEquals(run.getReport().get("count.rows.deleted"), "10");
    assertFalse(run.getReport().containsKey("count.rows.failed"));
  }

  @Test
  public void testChangedRolloutSkipsBeforeTheFirstDelete() {
    recheckResult = Optional.of("a new rollout started");
    RetiredTombstoneRun run = run(FOO, false, true);

    RetiredTombstoneSkippedException e =
        expectThrows(RetiredTombstoneSkippedException.class, () -> handler(2, 0).handle(run));

    assertEquals(e.getReason(), "a new rollout started");
    assertEquals(rows.urns().size(), 7);
    assertEquals(run.getReport().get("count.rows.found"), "10");
    assertEquals(run.getReport().get("count.rows.deleted"), "0");
    assertFalse(run.getReport().containsKey("count.rows.failed"));
  }

  @Test
  public void testFailedBatchKeepsWhatWasDeletedInTheRecord() {
    rows.failOnDelete = 2;
    RetiredTombstoneRun run = run(FOO, false, true);

    expectThrows(IllegalStateException.class, () -> handler(2, 0).handle(run));

    assertEquals(run.getReport().get("count.rows.deleted"), "4");
    assertEquals(run.getReport().get("rows.deletedUrns"), "2");
    assertEquals(
        rows.urns(),
        List.of("urn:li:bar:1", "urn:li:foo:3", "urn:li:foo:4", "urn:li:foo:5", "urn:li:foobar:1"));
  }

  @Test
  public void testLostLockStopsAfterTheBatch() {
    RetiredTombstoneRun run = run(FOO, false, false);

    expectThrows(RetiredEntitiesLockLostException.class, () -> handler(2, 0).handle(run));

    assertEquals(run.getReport().get("count.rows.deleted"), "4");
    assertEquals(rows.urns().size(), 5);
  }

  @Test
  public void testRejectsOutOfRangeSettings() {
    expectThrows(IllegalArgumentException.class, () -> handler(0, 0));
    expectThrows(IllegalArgumentException.class, () -> handler(1, -1));
  }

  private DeleteRetiredRowsHandler handler(final int batchSize, final long batchDelayMs) {
    return new DeleteRetiredRowsHandler(
        "deleteRows",
        rows,
        run -> {
          rechecks.incrementAndGet();
          if (recheckResult.isPresent()) {
            throw new RetiredTombstoneSkippedException(recheckResult.get());
          }
        },
        batchSize,
        batchDelayMs,
        sleeps::add);
  }

  private RetiredTombstoneRun run(
      final RetiredTombstone tombstone, final boolean reportOnly, final boolean lockHeld) {
    return new RetiredTombstoneRun(
        OP_CONTEXT,
        "run-1",
        tombstone,
        reportOnly,
        Map.of(),
        () -> {
          renewals.incrementAndGet();
          return lockHeld;
        });
  }

  /** Rows by urn and aspect, the number of versions of each; urns are listed in urn order. */
  private static final class FakeRows implements RetiredUrnRows {
    private final TreeMap<String, Map<String, Integer>> rowsByUrn = new TreeMap<>();
    @Nullable private String skipReason;
    @Nullable private Runnable afterFirstDelete;
    @Nullable private Runnable afterEachDelete;
    private boolean canCount = true;
    private int failOnDelete;
    private int deletes;
    private int counts;

    void add(final String urn, final String aspect, final int versions) {
      rowsByUrn.computeIfAbsent(urn, u -> new TreeMap<>()).merge(aspect, versions, Integer::sum);
    }

    List<String> urns() {
      return List.copyOf(rowsByUrn.keySet());
    }

    Map<String, Integer> aspects(final String urn) {
      return rowsByUrn.getOrDefault(urn, Map.of());
    }

    long rowCount() {
      return rowsByUrn.values().stream()
          .flatMap(aspects -> aspects.values().stream())
          .mapToLong(Integer::longValue)
          .sum();
    }

    @Nonnull
    @Override
    public String store() {
      return "rows";
    }

    @Nonnull
    @Override
    public Optional<String> skipReason(
        @Nonnull OperationContext opContext, @Nonnull RetiredTombstone tombstone) {
      return Optional.ofNullable(skipReason);
    }

    @Nonnull
    @Override
    public OptionalLong count(
        @Nonnull OperationContext opContext, @Nonnull RetiredTombstone tombstone) {
      counts++;
      if (!canCount) {
        return OptionalLong.empty();
      }
      return OptionalLong.of(
          typeUrns(tombstone, null).stream().mapToLong(urn -> rowsOf(urn, tombstone)).sum());
    }

    @Nonnull
    @Override
    public List<String> listUrns(
        @Nonnull OperationContext opContext,
        @Nonnull RetiredTombstone tombstone,
        @Nullable String afterUrn,
        int limit) {
      return typeUrns(tombstone, afterUrn).stream().limit(limit).toList();
    }

    @Override
    public int delete(
        @Nonnull OperationContext opContext,
        @Nonnull RetiredTombstone tombstone,
        @Nonnull List<String> urns) {
      deletes++;
      if (deletes == failOnDelete) {
        throw new IllegalStateException("delete failed");
      }
      int deleted = 0;
      for (String urn : urns) {
        deleted += rowsOf(urn, tombstone);
        if (tombstone.isAspect()) {
          rowsByUrn.get(urn).remove(tombstone.aspectName());
        } else {
          rowsByUrn.remove(urn);
        }
      }
      if (deletes == 1 && afterFirstDelete != null) {
        afterFirstDelete.run();
      }
      if (afterEachDelete != null) {
        afterEachDelete.run();
      }
      return deleted;
    }

    private int rowsOf(final String urn, final RetiredTombstone tombstone) {
      final Map<String, Integer> aspects = aspects(urn);
      return tombstone.isAspect()
          ? aspects.getOrDefault(tombstone.aspectName(), 0)
          : aspects.values().stream().mapToInt(Integer::intValue).sum();
    }

    private List<String> typeUrns(
        final RetiredTombstone tombstone, @Nullable final String afterUrn) {
      final String prefix = "urn:li:" + tombstone.entityType() + ":";
      return (afterUrn == null ? rowsByUrn : rowsByUrn.tailMap(afterUrn, false))
          .keySet().stream()
              .filter(urn -> urn.startsWith(prefix))
              .filter(urn -> rowsOf(urn, tombstone) > 0)
              .toList();
    }
  }
}
