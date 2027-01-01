package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredWriterPoolTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private final List<Long> sleeps = Collections.synchronizedList(new ArrayList<>());
  private final AtomicLong now = new AtomicLong();

  @BeforeMethod
  public void setup() {
    sleeps.clear();
    now.set(0);
  }

  @Test
  public void testTheWritersWriteABatchAtOnceAndHandBackTheResultsInOrder() {
    RetiredWriterPool pool = pool(4);
    // Each write waits for the other three: only four writers at once get past it.
    CyclicBarrier together = new CyclicBarrier(4);
    Set<String> threads = ConcurrentHashMap.newKeySet();
    List<Integer> items = IntStream.range(0, 8).boxed().toList();
    List<String> written = new ArrayList<>();

    try (RetiredWriterPool.Pass writes = pool.open(run(() -> true), 0)) {
      writes.writeAll(
          items,
          item -> {
            threads.add(Thread.currentThread().getName());
            try {
              together.await(10, TimeUnit.SECONDS);
            } catch (Exception e) {
              throw new IllegalStateException("the writers didn't run at once", e);
            }
            return "w" + item;
          },
          (item, result) -> written.add(result));
    }

    assertEquals(written, List.of("w0", "w1", "w2", "w3", "w4", "w5", "w6", "w7"));
    assertEquals(threads.size(), 4);
    assertTrue(threads.stream().allMatch(name -> name.startsWith("retired-writer-oldThing-")));
  }

  @Test
  public void testEveryWriteHasFinishedWhenTheBatchReturns() {
    RetiredWriterPool pool = pool(4);
    AtomicInteger running = new AtomicInteger();
    AtomicInteger finished = new AtomicInteger();

    try (RetiredWriterPool.Pass writes = pool.open(run(() -> true), 0)) {
      writes.writeAll(
          IntStream.range(0, 12).boxed().toList(),
          item -> {
            running.incrementAndGet();
            try {
              Thread.sleep(10);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            running.decrementAndGet();
            return finished.incrementAndGet();
          },
          (item, result) -> {});

      assertEquals(running.get(), 0);
      assertEquals(finished.get(), 12);
    }
  }

  @Test
  public void testALostLockStopsEveryWriterAndEveryLaterBatch() {
    RetiredWriterPool pool = pool(4);
    AtomicInteger writesDone = new AtomicInteger();
    List<Integer> items = IntStream.range(0, 100).boxed().toList();

    try (RetiredWriterPool.Pass writes = pool.open(run(() -> false), 0)) {
      expectThrows(
          RetiredEntitiesLockLostException.class,
          () ->
              writes.writeAll(
                  items,
                  item -> {
                    // Each write takes as long as the renewal interval, so the next one renews.
                    now.addAndGet(RetiredWriterPool.LOCK_RENEW_INTERVAL_MS);
                    return writesDone.incrementAndGet();
                  },
                  (item, result) -> {}));
      int afterTheLoss = writesDone.get();

      // At most the four writes already under way.
      assertTrue(afterTheLoss >= 1 && afterTheLoss <= 4, "wrote " + afterTheLoss);
      expectThrows(
          RetiredEntitiesLockLostException.class,
          () -> writes.writeAll(items, item -> writesDone.incrementAndGet(), (item, r) -> {}));
      assertEquals(writesDone.get(), afterTheLoss);
    }
  }

  @Test
  public void testALostLockWinsOverAFailedWrite() {
    RetiredWriterPool pool = pool(1);

    try (RetiredWriterPool.Pass writes = pool.open(run(() -> false), 0)) {
      expectThrows(
          RetiredEntitiesLockLostException.class,
          () ->
              writes.writeAll(
                  List.of(1, 2),
                  item -> {
                    now.addAndGet(RetiredWriterPool.LOCK_RENEW_INTERVAL_MS);
                    return item;
                  },
                  (item, result) -> {
                    throw new IllegalStateException("couldn't record it");
                  }));
    }
  }

  @Test
  public void testAWriteThatThrowsStopsThePassAfterTheWritesBeforeIt() {
    RetiredWriterPool pool = pool(1);
    List<Integer> written = new ArrayList<>();

    try (RetiredWriterPool.Pass writes = pool.open(run(() -> true), 0)) {
      expectThrows(
          IllegalStateException.class,
          () ->
              writes.writeAll(
                  List.of(1, 2, 3),
                  item -> {
                    if (item == 2) {
                      throw new IllegalStateException("GMS is down");
                    }
                    return item;
                  },
                  (item, result) -> written.add(result)));
    }

    assertEquals(written, List.of(1));
  }

  @Test
  public void testEachWriterPausesBetweenItsOwnWritesOnly() {
    RetiredWriterPool pool = pool(1);

    try (RetiredWriterPool.Pass writes = pool.open(run(() -> true), 50)) {
      writes.writeAll(List.of(1, 2), item -> item, (item, result) -> {});
      writes.writeAll(List.of(3), item -> item, (item, result) -> {});
    }

    assertEquals(sleeps, List.of(50L, 50L));
  }

  @Test
  public void testTheFirstFailureIsTheEarliestHandedOut() {
    RetiredWriterPool.FirstFailure first = new RetiredWriterPool.FirstFailure();

    first.record(5, "five");
    first.record(2, "two");
    first.record(9, "nine");

    assertEquals(first.message(), "two");
  }

  private RetiredWriterPool pool(int writers) {
    return new RetiredWriterPool(writers, sleeps::add, now::get);
  }

  private static RetiredTombstoneRun run(BooleanSupplier lockHeld) {
    return new RetiredTombstoneRun(
        OP_CONTEXT,
        "run-1",
        RetiredTombstone.ofEntityType("oldThing", false),
        false,
        Map.of(),
        lockHeld);
  }
}
