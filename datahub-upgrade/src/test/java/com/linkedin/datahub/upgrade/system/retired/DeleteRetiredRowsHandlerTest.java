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
  private static final RetiredTombstone FOO = RetiredTombstone.ofEntityType("foo");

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
      rows.add("urn:li:foo:" + i, 2);
    }
    rows.add("urn:li:foobar:1", 3);
    rows.add("urn:li:bar:1", 1);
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
        Map.of("count.rows.found", "0", "count.rows.deleted", "0", "rows.deletedUrns", "0"));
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
  public void testAspectTombstoneIsLeftAlone() {
    RetiredTombstoneRun run = run(RetiredTombstone.ofAspect("foo", "oldAspect"), false, true);

    handler(2, 0).handle(run);

    assertEquals(
        run.getReport(),
        Map.of("rows.skipReason", DeleteRetiredRowsHandler.ASPECT_TOMBSTONE_REASON));
    assertEquals(rows.urns().size(), 7);
    assertEquals(rows.counts, 0);
  }

  @Test
  public void testMissingTableIsSkippedWithItsReason() {
    rows.missingReason = "no such table";
    RetiredTombstoneRun run = run(FOO, false, true);

    handler(2, 0).handle(run);

    assertEquals(run.getReport(), Map.of("rows.skipReason", "no such table"));
    assertEquals(rows.urns().size(), 7);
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
        () -> {
          renewals.incrementAndGet();
          return lockHeld;
        });
  }

  /** Rows by urn, listed in urn order. */
  private static final class FakeRows implements RetiredUrnRows {
    private final TreeMap<String, Integer> rowsByUrn = new TreeMap<>();
    @Nullable private String missingReason;
    private boolean canCount = true;
    private int failOnDelete;
    private int deletes;
    private int counts;

    void add(final String urn, final int rowCount) {
      rowsByUrn.put(urn, rowCount);
    }

    List<String> urns() {
      return List.copyOf(rowsByUrn.keySet());
    }

    @Nonnull
    @Override
    public String store() {
      return "rows";
    }

    @Nonnull
    @Override
    public Optional<String> missingReason(@Nonnull OperationContext opContext) {
      return Optional.ofNullable(missingReason);
    }

    @Nonnull
    @Override
    public OptionalLong count(@Nonnull OperationContext opContext, @Nonnull String entityType) {
      counts++;
      if (!canCount) {
        return OptionalLong.empty();
      }
      return OptionalLong.of(typeUrns(entityType, null).stream().mapToLong(rowsByUrn::get).sum());
    }

    @Nonnull
    @Override
    public List<String> listUrns(
        @Nonnull OperationContext opContext,
        @Nonnull String entityType,
        @Nullable String afterUrn,
        int limit) {
      return typeUrns(entityType, afterUrn).stream().limit(limit).toList();
    }

    @Override
    public int delete(@Nonnull OperationContext opContext, @Nonnull List<String> urns) {
      deletes++;
      if (deletes == failOnDelete) {
        throw new IllegalStateException("delete failed");
      }
      int deleted = 0;
      for (String urn : urns) {
        Integer count = rowsByUrn.remove(urn);
        deleted += count == null ? 0 : count;
      }
      return deleted;
    }

    private List<String> typeUrns(final String entityType, @Nullable final String afterUrn) {
      final String prefix = "urn:li:" + entityType + ":";
      return (afterUrn == null ? rowsByUrn : rowsByUrn.tailMap(afterUrn, false))
          .keySet().stream().filter(urn -> urn.startsWith(prefix)).toList();
    }
  }
}
