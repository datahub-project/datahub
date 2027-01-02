package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.LongSupplier;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Records that this deployment runs this version, and which tombstones the version has, in the
 * {@link RetiredCleanupHistoryStore}. {@link DeleteRetiredEntitiesStep} uses the history to delete
 * only on an upgrade from a release that also had the tombstone.
 *
 * <p>Runs first in the job, whether or not the cleanup is on, so a later step that fails can't lose
 * the record. A rerun of the same version adds nothing. A release is recorded when its job starts,
 * not once its rollout finished: the run that deletes waits for old pods itself, and a rollback
 * records its own release, so the next upgrade waits.
 *
 * <p>Optional: a failure is logged and the job carries on. The history then doesn't show this
 * version as the newest entry, so the cleanup waits.
 */
@Slf4j
public class RecordRetiredReleaseStep implements UpgradeStep {

  static final String STEP_ID = "record-retired-release";

  private final RetiredCleanupHistoryStore historyStore;
  private final RetiredTombstoneSource tombstoneSource;
  private final String version;
  private final LongSupplier clock;

  /**
   * @param version this build's version, as {@code GitVersion} reports it
   */
  public RecordRetiredReleaseStep(
      @Nonnull final RetiredCleanupHistoryStore historyStore,
      @Nonnull final RetiredTombstoneSource tombstoneSource,
      @Nonnull final String version,
      @Nonnull final LongSupplier clock) {
    this.historyStore = historyStore;
    this.tombstoneSource = tombstoneSource;
    this.version = version;
    this.clock = clock;
  }

  @Override
  public String id() {
    return STEP_ID;
  }

  @Override
  public boolean isOptional() {
    return true;
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    return context -> {
      try {
        final OperationContext opContext = Objects.requireNonNull(context.opContext());
        final List<RetiredTombstone> tombstones = tombstoneSource.tombstones(opContext);
        final long now = clock.getAsLong();
        historyStore.update(
            opContext,
            history -> RetiredCleanupRules.withRelease(history, version, tombstones, now));
        log.info(
            "{}: recorded version {} (release {}) with {} tombstone(s)",
            id(),
            version,
            RetiredRelease.ofVersion(version).map(RetiredRelease::toString).orElse("unreadable"),
            tombstones.size());
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.SUCCEEDED);
      } catch (RuntimeException e) {
        log.warn(
            "{}: failed to record version {}; the retired-entity cleanup waits until a later"
                + " upgrade is recorded",
            id(),
            version,
            e);
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
      }
    };
  }
}
