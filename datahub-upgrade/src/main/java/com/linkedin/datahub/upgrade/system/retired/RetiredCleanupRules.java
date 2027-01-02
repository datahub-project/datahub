package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.data.template.StringArray;
import com.linkedin.upgrade.RetiredCleanupHistory;
import com.linkedin.upgrade.RetiredCleanupRelease;
import com.linkedin.upgrade.RetiredCleanupReleaseArray;
import com.linkedin.upgrade.RetiredTombstoneCleanupState;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * When the retired-entity cleanup may delete a tombstone's data, worked out from the {@link
 * RetiredCleanupHistory}.
 *
 * <p>The cleanup deletes one release after the tombstone ships: only on an upgrade, and only if the
 * release the deployment came from also had the tombstone, so a rollback target never still uses
 * the data. "Came from" is the newest recorded release other than the current one; hotfixes belong
 * to the release they fix, so a hotfix and a rerun never count as an upgrade. A version that can't
 * be read never counts, and neither does a history that doesn't show the current version as the
 * newest entry, such as when recording it failed: in each case the cleanup waits.
 */
final class RetiredCleanupRules {

  /** Most releases the history keeps; older ones are dropped. */
  static final int MAX_RELEASES = 50;

  /**
   * Whether the history lets a tombstone be deleted in this run, and why not.
   *
   * @param release the current release, or null when its version can't be read
   * @param cameFrom the release the deployment came from, or null when there is none or it can't be
   *     read
   * @param deleteAfter the release after which an upgrade can delete the tombstone: an upgrade from
   *     it, or from a later release, deletes. Null when unknown
   */
  record Decision(
      boolean passes,
      @Nullable String reason,
      @Nullable RetiredRelease release,
      @Nullable RetiredRelease cameFrom,
      @Nullable RetiredRelease deleteAfter) {}

  private RetiredCleanupRules() {}

  /**
   * Adds {@code version} to {@code history} as the newest release, with the tombstones it has.
   * Nothing changes when it already is the newest entry, so a rerun of the same version adds
   * nothing. Drops the oldest entries past {@value #MAX_RELEASES}. Modifies and returns {@code
   * history}.
   */
  @Nonnull
  static RetiredCleanupHistory withRelease(
      @Nonnull final RetiredCleanupHistory history,
      @Nonnull final String version,
      @Nonnull final List<RetiredTombstone> tombstones,
      final long nowMs) {
    // A copy: a field left at its default holds a read-only list.
    final RetiredCleanupReleaseArray releases =
        new RetiredCleanupReleaseArray(history.getReleases());
    if (!releases.isEmpty() && version.equals(releases.get(releases.size() - 1).getVersion())) {
      return history;
    }
    final RetiredCleanupRelease entry =
        new RetiredCleanupRelease()
            .setVersion(version)
            .setTombstones(new StringArray(tombstones.stream().map(RetiredTombstone::key).toList()))
            .setRecordedAtMs(nowMs);
    RetiredRelease.ofVersion(version).ifPresent(release -> entry.setRelease(release.toString()));
    releases.add(entry);
    while (releases.size() > MAX_RELEASES) {
      releases.remove(0);
    }
    return history.setReleases(releases);
  }

  /** Whether {@code tombstone} may be deleted in a run of {@code currentVersion}. */
  @Nonnull
  static Decision decide(
      @Nonnull final RetiredCleanupHistory history,
      @Nonnull final String currentVersion,
      @Nonnull final RetiredTombstone tombstone) {
    final RetiredCleanupReleaseArray releases = history.getReleases();
    final Optional<RetiredRelease> current = RetiredRelease.ofVersion(currentVersion);
    if (current.isEmpty()) {
      return waiting("version " + currentVersion + " can't be read as a release", null, null);
    }
    final RetiredRelease release = current.get();
    if (releases.isEmpty()
        || !currentVersion.equals(releases.get(releases.size() - 1).getVersion())) {
      return waiting("the history doesn't record version " + currentVersion, release, null);
    }
    RetiredCleanupRelease cameFromEntry = null;
    for (int i = releases.size() - 2; i >= 0; i--) {
      final RetiredCleanupRelease entry = releases.get(i);
      if (!release.toString().equals(entry.getRelease())) {
        cameFromEntry = entry;
        break;
      }
    }
    if (cameFromEntry == null) {
      return waiting("no release before " + release + " is recorded", release, null);
    }
    final Optional<RetiredRelease> cameFrom = RetiredRelease.parse(cameFromEntry.getRelease());
    if (cameFrom.isEmpty()) {
      return waiting(
          "came from version " + cameFromEntry.getVersion() + ", which can't be read as a release",
          release,
          null);
    }
    if (cameFrom.get().compareTo(release) > 0) {
      return waiting(
          "not an upgrade: came from the later release " + cameFrom.get(), release, cameFrom.get());
    }
    if (cameFromEntry.getTombstones().stream().noneMatch(tombstone.key()::equalsIgnoreCase)) {
      return waiting(
          "came from release " + cameFrom.get() + ", which didn't have the tombstone",
          release,
          cameFrom.get());
    }
    return new Decision(true, null, release, cameFrom.get(), cameFrom.get());
  }

  /**
   * Whether a run that deleted, or would have deleted, settles the tombstone: a full scan that
   * found nothing, in an upgrade the wait rule lets delete, to a release later than the last delete
   * that found data. So a rerun never settles, and nor does a run that deleted with the
   * immediate-delete override before the release it came from had the tombstone.
   */
  static boolean settles(
      @Nullable final RetiredTombstoneCleanupState state,
      @Nonnull final Decision decision,
      final boolean foundNothing) {
    if (!decision.passes() || !foundNothing || state == null || decision.release() == null) {
      return false;
    }
    return RetiredRelease.parse(state.getDeletedInRelease())
        .map(deleted -> decision.release().compareTo(deleted) > 0)
        .orElse(false);
  }

  /** A tombstone waits, on an upgrade from the current release when it's known. */
  @Nonnull
  private static Decision waiting(
      @Nonnull final String reason,
      @Nullable final RetiredRelease release,
      @Nullable final RetiredRelease cameFrom) {
    return new Decision(false, reason, release, cameFrom, release);
  }

  /**
   * The key {@code tombstone}'s state is stored under in {@code states}: the stored key that names
   * it without regard to case, as the registry matches retired names, or else its own key. So a
   * release that respells a tombstone's case keeps its state.
   */
  @Nonnull
  static String stateKey(
      @Nonnull final Map<String, ?> states, @Nonnull final RetiredTombstone tombstone) {
    final String key = tombstone.key();
    if (states.containsKey(key)) {
      return key;
    }
    return states.keySet().stream().filter(key::equalsIgnoreCase).findFirst().orElse(key);
  }
}
