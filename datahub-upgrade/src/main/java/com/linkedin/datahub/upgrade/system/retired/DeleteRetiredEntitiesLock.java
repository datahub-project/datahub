package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DATA_HUB_UPGRADE_RESULT_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.boot.BootstrapStep;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Stops two cleanup runs from overlapping.
 *
 * <p>The lock is a {@code dataHubUpgradeResult} aspect on a fixed {@code dataHubUpgrade} urn. A
 * held lock has state {@code IN_PROGRESS}, the holder's run id, and the time of its last renewal. A
 * released lock has state {@code SUCCEEDED}. A run takes the lock by creating the aspect, which is
 * dropped if it already exists, or by replacing a released or stale one with a write that requires
 * the version it read. It then reads the lock back to see whether it won: in a system context a
 * losing conditional write is dropped without an exception, so the stored value is the only
 * reliable answer. Reads go to the primary database, since a lagging read replica could hide the
 * write just made. The same pattern backs the metadata-test execution lease.
 *
 * <p>A losing create is dropped quietly. A losing versioned write, when two runs take over the same
 * stale lock at once, is also logged by the entity service as an ERROR, since version checks have
 * no quiet mode; that line is expected, and the read-back handles the race.
 *
 * <p>A run that stops renewing the lock for the configured time is treated as gone, and the next
 * run takes over. Wall clocks decide staleness, so large clock skew between runs can cause an early
 * takeover.
 *
 * <p>Not thread-safe: one instance serves one run at a time.
 */
@Slf4j
public class DeleteRetiredEntitiesLock {

  static final String LOCK_UPGRADE_ID = "delete-retired-entities-lock";
  static final String HOLDER_KEY = "holder";

  /**
   * A renewal still reads the lock, but skips the write within this fraction of the TTL after the
   * last confirmed write: the lock can't go stale that soon.
   */
  static final int RENEW_EVERY_TTL_FRACTION = 3;

  private static final Urn LOCK_URN =
      Objects.requireNonNull(BootstrapStep.getUpgradeUrn(LOCK_UPGRADE_ID));

  private final EntityService<?> entityService;
  private final long ttlMs;
  private final LongSupplier clock;

  /** The holder whose write this instance last confirmed by reading it back, and when. */
  @Nullable private String confirmedHolder;

  private long confirmedAtMs;

  /**
   * @param ttlMs how long a lock may go without renewal before another run takes it over; must be
   *     positive
   */
  public DeleteRetiredEntitiesLock(
      @Nonnull final EntityService<?> entityService,
      final long ttlMs,
      @Nonnull final LongSupplier clock) {
    if (ttlMs <= 0) {
      // Every held lock would count as stale, so the lock would exclude nothing.
      throw new IllegalArgumentException("The lock TTL must be positive, got " + ttlMs + " ms");
    }
    this.entityService = entityService;
    this.ttlMs = ttlMs;
    this.clock = clock;
  }

  /**
   * Takes the lock for {@code holder}. Returns false if another run holds it or took it first.
   *
   * @throws IllegalStateException if the lock can't be read, or the write didn't take effect and no
   *     other run changed the lock, so the failure isn't a lost race
   */
  public boolean tryAcquire(@Nonnull OperationContext opContext, @Nonnull final String holder) {
    final LockSnapshot current = read(opContext);
    final long now = clock.getAsLong();
    final RuntimeException writeError;
    if (current == null) {
      writeError = write(opContext, held(holder, now), ChangeType.CREATE, null);
    } else if (isFree(current.lock(), now)) {
      writeError = write(opContext, held(holder, now), ChangeType.UPSERT, current.version());
    } else {
      log.info(
          "The retired-entity cleanup lock is held by run {}, last renewed at {}",
          holderOf(current.lock()),
          current.lock().getTimestampMs());
      return false;
    }
    final LockSnapshot after = read(opContext);
    if (isHeldBy(after, holder)) {
      confirm(holder, now);
      return true;
    }
    if (after != null && (current == null || !after.lock().equals(current.lock()))) {
      log.info("Run {} took the retired-entity cleanup lock first", holderOf(after.lock()));
      return false;
    }
    throw new IllegalStateException(
        "Failed to write the retired-entity cleanup lock for run " + holder, writeError);
  }

  /**
   * Checks that {@code holder} still holds the lock and pushes its expiry out. Returns false if it
   * no longer does, for example because another run took it over after this run went quiet for too
   * long, or an operator reset it. Every call reads the lock, so call it between batches, not per
   * item. The write is skipped if this instance confirmed the lock for {@code holder} less than a
   * {@link #RENEW_EVERY_TTL_FRACTION third} of the TTL ago.
   *
   * @throws IllegalStateException if the lock can't be read
   */
  public boolean renew(@Nonnull OperationContext opContext, @Nonnull final String holder) {
    final LockSnapshot current = read(opContext);
    if (!isHeldBy(current, holder)) {
      forget(holder);
      return false;
    }
    final long now = clock.getAsLong();
    if (holder.equals(confirmedHolder) && now - confirmedAtMs < ttlMs / RENEW_EVERY_TTL_FRACTION) {
      return true;
    }
    final RuntimeException writeError =
        write(opContext, held(holder, now), ChangeType.UPSERT, current.version());
    final LockSnapshot after = read(opContext);
    if (!isHeldBy(after, holder)) {
      forget(holder);
      return false;
    }
    if (after.lock().getTimestampMs() == now) {
      confirm(holder, now);
    } else {
      log.warn(
          "Failed to renew the retired-entity cleanup lock for run {}; it goes stale at {} unless a"
              + " later renewal succeeds",
          holder,
          after.lock().getTimestampMs() + ttlMs,
          writeError);
    }
    return true;
  }

  /**
   * Releases the lock if {@code holder} still holds it, and does nothing otherwise, so it's safe to
   * call on every exit path. A failed release only delays the next run until the lock goes stale,
   * so it's logged, not thrown.
   */
  public void release(@Nonnull OperationContext opContext, @Nonnull final String holder) {
    forget(holder);
    try {
      final LockSnapshot current = read(opContext);
      if (!isHeldBy(current, holder)) {
        return;
      }
      final DataHubUpgradeResult released =
          new DataHubUpgradeResult()
              .setState(DataHubUpgradeState.SUCCEEDED)
              .setTimestampMs(clock.getAsLong())
              .setResult(new StringMap(Map.of(HOLDER_KEY, holder)));
      final RuntimeException writeError =
          write(opContext, released, ChangeType.UPSERT, current.version());
      if (writeError != null) {
        throw writeError;
      }
    } catch (RuntimeException e) {
      log.warn(
          "Failed to release the retired-entity cleanup lock held by run {}; the next run waits"
              + " until it goes stale",
          holder,
          e);
    }
  }

  private boolean isFree(@Nonnull final DataHubUpgradeResult lock, final long now) {
    // Subtracting, rather than adding the TTL to the timestamp, can't overflow for a huge TTL.
    return lock.getState() != DataHubUpgradeState.IN_PROGRESS
        || now - lock.getTimestampMs() > ttlMs;
  }

  private void confirm(@Nonnull final String holder, final long now) {
    confirmedHolder = holder;
    confirmedAtMs = now;
  }

  private void forget(@Nonnull final String holder) {
    if (holder.equals(confirmedHolder)) {
      confirmedHolder = null;
    }
  }

  private static boolean isHeldBy(
      @Nullable final LockSnapshot snapshot, @Nonnull final String holder) {
    return snapshot != null
        && snapshot.lock().getState() == DataHubUpgradeState.IN_PROGRESS
        && holder.equals(holderOf(snapshot.lock()));
  }

  @Nullable
  private static String holderOf(@Nonnull final DataHubUpgradeResult lock) {
    return lock.hasResult() ? lock.getResult().get(HOLDER_KEY) : null;
  }

  @Nonnull
  private static DataHubUpgradeResult held(@Nonnull final String holder, final long now) {
    return new DataHubUpgradeResult()
        .setState(DataHubUpgradeState.IN_PROGRESS)
        .setTimestampMs(now)
        .setResult(new StringMap(Map.of(HOLDER_KEY, holder)));
  }

  /**
   * Writes the lock and returns the error if the write threw. A write that loses a conditional
   * check throws in a request context and is dropped without an exception in a system context, so
   * the caller reads the lock back to tell a lost race from a failed write.
   */
  @Nullable
  private RuntimeException write(
      @Nonnull OperationContext opContext,
      @Nonnull final DataHubUpgradeResult lock,
      @Nonnull final ChangeType changeType,
      @Nullable final String expectedVersion) {
    return RetiredUpgradeAspects.write(
        entityService,
        opContext,
        LOCK_URN,
        DATA_HUB_UPGRADE_RESULT_ASPECT_NAME,
        lock,
        changeType,
        expectedVersion,
        clock.getAsLong());
  }

  @Nullable
  private LockSnapshot read(@Nonnull OperationContext opContext) {
    final RetiredUpgradeAspects.Versioned stored;
    try {
      stored =
          RetiredUpgradeAspects.read(
              entityService, opContext, LOCK_URN, DATA_HUB_UPGRADE_RESULT_ASPECT_NAME);
    } catch (Exception e) {
      throw new IllegalStateException("Failed to read the retired-entity cleanup lock", e);
    }
    return stored == null
        ? null
        : new LockSnapshot(new DataHubUpgradeResult(stored.value()), stored.version());
  }

  private record LockSnapshot(@Nonnull DataHubUpgradeResult lock, @Nonnull String version) {}
}
