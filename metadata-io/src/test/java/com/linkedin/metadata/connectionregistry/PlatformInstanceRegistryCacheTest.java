package com.linkedin.metadata.connectionregistry;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;

import java.time.Clock;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.testng.annotations.Test;

public class PlatformInstanceRegistryCacheTest {

  private static final List<ConnectionClaim> CLAIMS = List.of();

  private static ConnectionClaimStore store() {
    ConnectionClaimStore store = mock(ConnectionClaimStore.class);
    when(store.load()).thenReturn(CLAIMS);
    return store;
  }

  private static Clock clock(AtomicLong now) {
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenAnswer(invocation -> now.get());
    return clock;
  }

  @Test
  public void testClaimsAreLoadedOnceUntilRefreshed() {
    ConnectionClaimStore store = store();
    // A long interval, so only explicit refreshes reload in this test.
    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(store, 3600, Clock.systemUTC())) {
      cache.getClaims();
      cache.getClaims();
      verify(store, times(1)).load();

      cache.refresh();
      cache.getClaims();
      verify(store, times(2)).load();
    }
  }

  @Test
  public void testWithNoIntervalClaimsAreReloadedAtMostOncePerSecond() {
    // With no interval, each OpenLineage dataset lookup reads the claims: one event must not
    // scan storage once per dataset.
    ConnectionClaimStore store = store();
    AtomicLong now = new AtomicLong();
    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(store, 0, clock(now))) {
      cache.getClaims();
      now.addAndGet(PlatformInstanceRegistryCache.ON_DEMAND_MAX_AGE.toMillis() - 1);
      cache.getClaims();
      verify(store, times(1)).load();

      now.addAndGet(1);
      cache.getClaims();
      verify(store, times(2)).load();
    }
  }

  @Test
  public void testFailedFirstLoadIsNotRetriedWithinTheBackoff() {
    ConnectionClaimStore store = mock(ConnectionClaimStore.class);
    AtomicLong now = new AtomicLong();
    // The load takes longer to fail than the 10 s back-off.
    when(store.load())
        .thenAnswer(
            invocation -> {
              now.addAndGet(15_000L);
              throw new IllegalStateException("storage unavailable");
            })
        .thenReturn(CLAIMS);

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(store, 3600, clock(now))) {
      assertThrows(IllegalStateException.class, cache::getClaims);
      now.addAndGet(1_000L);
      assertThrows(IllegalStateException.class, cache::getClaims);
      verify(store, times(1)).load();

      // The back-off counts from the failure, so the next load runs only once it has passed.
      now.addAndGet(10_000L);
      assertSame(cache.getClaims(), CLAIMS);
    }
  }

  @Test
  public void testAnErrorFromTheFirstLoadAlsoBacksOff() {
    ConnectionClaimStore store = mock(ConnectionClaimStore.class);
    when(store.load()).thenThrow(new OutOfMemoryError("scan too large"));

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(store, 3600, clock(new AtomicLong()))) {
      assertThrows(OutOfMemoryError.class, cache::getClaims);
      assertThrows(IllegalStateException.class, cache::getClaims);
      verify(store, times(1)).load();
    }
  }
}
