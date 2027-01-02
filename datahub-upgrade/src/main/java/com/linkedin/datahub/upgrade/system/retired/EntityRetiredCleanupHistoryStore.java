package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.common.urn.Urn;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.boot.BootstrapStep;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.upgrade.RetiredCleanupHistory;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Objects;
import java.util.function.LongSupplier;
import java.util.function.UnaryOperator;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps the history as the {@value #ASPECT_NAME} aspect of one fixed {@code dataHubUpgrade} urn.
 * The generic entity APIs read upgrade records only with the Manage System Operations privilege. A
 * release older than the aspect skips it through the unknown-aspect tolerance.
 *
 * <p>An update writes with the version it read and reads the history back: in a system context a
 * write that lost to another run's is dropped without an exception, so the stored value is the only
 * reliable answer. It retries from a fresh read up to {@value #MAX_ATTEMPTS} times.
 */
@Slf4j
public class EntityRetiredCleanupHistoryStore implements RetiredCleanupHistoryStore {

  static final String ASPECT_NAME = "retiredCleanupHistory";
  static final String HISTORY_UPGRADE_ID = "delete-retired-entities-history";
  static final int MAX_ATTEMPTS = 3;

  static final Urn HISTORY_URN =
      Objects.requireNonNull(BootstrapStep.getUpgradeUrn(HISTORY_UPGRADE_ID));

  private final EntityService<?> entityService;
  private final LongSupplier clock;

  public EntityRetiredCleanupHistoryStore(
      @Nonnull final EntityService<?> entityService, @Nonnull final LongSupplier clock) {
    this.entityService = entityService;
    this.clock = clock;
  }

  @Nonnull
  @Override
  public RetiredCleanupHistory read(@Nonnull OperationContext opContext) {
    final RetiredUpgradeAspects.Versioned stored = readStored(opContext);
    return stored == null ? new RetiredCleanupHistory() : toHistory(stored);
  }

  @Nonnull
  @Override
  public RetiredCleanupHistory update(
      @Nonnull OperationContext opContext,
      @Nonnull final UnaryOperator<RetiredCleanupHistory> change) {
    RuntimeException lastError = null;
    for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
      final RetiredUpgradeAspects.Versioned before = readStored(opContext);
      final RetiredCleanupHistory current =
          before == null ? new RetiredCleanupHistory() : toHistory(before);
      final RetiredCleanupHistory wanted = change.apply(copy(current));
      if (before != null && wanted.equals(current)) {
        return current;
      }
      lastError =
          RetiredUpgradeAspects.write(
              entityService,
              opContext,
              HISTORY_URN,
              ASPECT_NAME,
              wanted,
              before == null ? ChangeType.CREATE : ChangeType.UPSERT,
              before == null ? null : before.version(),
              clock.getAsLong());
      final RetiredUpgradeAspects.Versioned after = readStored(opContext);
      if (after != null && toHistory(after).equals(wanted)) {
        return wanted;
      }
      if (sameVersion(before, after)) {
        // Nobody else wrote in between, so the write itself failed: retrying won't help.
        break;
      }
      log.info(
          "Another run changed the retired-entity cleanup history; retrying ({}/{})",
          attempt,
          MAX_ATTEMPTS);
    }
    throw new IllegalStateException(
        "Failed to write the retired-entity cleanup history", lastError);
  }

  @Nullable
  private RetiredUpgradeAspects.Versioned readStored(@Nonnull OperationContext opContext) {
    try {
      return RetiredUpgradeAspects.read(entityService, opContext, HISTORY_URN, ASPECT_NAME);
    } catch (Exception e) {
      throw new IllegalStateException("Failed to read the retired-entity cleanup history", e);
    }
  }

  private static boolean sameVersion(
      @Nullable final RetiredUpgradeAspects.Versioned before,
      @Nullable final RetiredUpgradeAspects.Versioned after) {
    return before == null
        ? after == null
        : after != null && before.version().equals(after.version());
  }

  @Nonnull
  private static RetiredCleanupHistory toHistory(
      @Nonnull final RetiredUpgradeAspects.Versioned stored) {
    return copy(new RetiredCleanupHistory(stored.value()));
  }

  @Nonnull
  private static RetiredCleanupHistory copy(@Nonnull final RetiredCleanupHistory history) {
    try {
      final RetiredCleanupHistory copy = history.copy();
      // Sets the defaults of fields left out, so equals compares like with like.
      copy.setReleases(copy.getReleases());
      copy.setTombstones(copy.getTombstones());
      return copy;
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }
}
