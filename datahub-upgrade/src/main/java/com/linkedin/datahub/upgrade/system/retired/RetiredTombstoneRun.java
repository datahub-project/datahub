package com.linkedin.datahub.upgrade.system.retired;

import io.datahubproject.metadata.context.OperationContext;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;
import javax.annotation.Nonnull;
import lombok.Getter;

/**
 * One tombstone in one cleanup run. Checks and handlers read the tombstone and the mode from it,
 * and add what they found or did to its report, which is saved as the tombstone's record.
 *
 * <p>It also holds the record the last run that deleted saved for the tombstone, so a check or
 * handler can read back the referrers that run couldn't remove ({@link #previousPending}). In a run
 * that deletes, those entries are copied into the new report up front, so a tombstone that is
 * skipped or fails keeps them; a handler that removes references replaces its store's entries with
 * {@link #setPending}.
 */
public final class RetiredTombstoneRun {

  @Getter @Nonnull private final OperationContext opContext;

  /**
   * The cleanup run this tombstone belongs to. Every tombstone of one run has the same id, so a
   * check can keep what it learned for the rest of the run.
   */
  @Getter @Nonnull private final String runId;

  @Getter @Nonnull private final RetiredTombstone tombstone;

  /** When true, checks and handlers record what they would do and change nothing. */
  @Getter private final boolean reportOnly;

  private final Map<String, String> previousRecord;
  private final BooleanSupplier lockRenewer;
  private final Map<String, String> report = new LinkedHashMap<>();

  /**
   * @param previousRecord the record the last run that deleted saved for the tombstone; empty when
   *     there is none
   * @param lockRenewer renews the cleanup lock, returning false if this run no longer holds it
   */
  public RetiredTombstoneRun(
      @Nonnull OperationContext opContext,
      @Nonnull final String runId,
      @Nonnull final RetiredTombstone tombstone,
      final boolean reportOnly,
      @Nonnull final Map<String, String> previousRecord,
      @Nonnull final BooleanSupplier lockRenewer) {
    this.opContext = opContext;
    this.runId = runId;
    this.tombstone = tombstone;
    this.reportOnly = reportOnly;
    this.previousRecord = Map.copyOf(previousRecord);
    this.lockRenewer = lockRenewer;
    if (!reportOnly) {
      this.previousRecord.forEach(
          (key, value) -> {
            if (RetiredRecordKeys.parsePending(key) != null) {
              report.put(key, value);
            }
          });
    }
  }

  /**
   * Renews the cleanup lock. A check or handler that can run longer than the lock's TTL (an hour)
   * must call this between batches, or another run may take the lock over and work on the same
   * data.
   *
   * @throws RetiredEntitiesLockLostException if another run has taken the lock over, or the lock
   *     can't be read, so this run can't tell whether it still holds it. Don't catch it: the step
   *     stops the run.
   */
  public void renewLock() {
    final boolean held;
    try {
      held = lockRenewer.getAsBoolean();
    } catch (RuntimeException e) {
      throw new RetiredEntitiesLockLostException(tombstone, e);
    }
    if (!held) {
      throw new RetiredEntitiesLockLostException(tombstone, null);
    }
  }

  /**
   * Adds an entry to the tombstone's record, replacing an earlier entry with the same key.
   *
   * @throws IllegalArgumentException for a key the step writes itself, such as {@code status}
   */
  public void report(@Nonnull final String key, @Nonnull final String value) {
    if (DeleteRetiredEntitiesStep.RESERVED_KEYS.contains(key)) {
      throw new IllegalArgumentException(
          "Record key '" + key + "' is written by the cleanup step; report under another key");
    }
    report.put(key, value);
  }

  /** Writes one of the step's own record entries, which checks and handlers can't overwrite. */
  void recordOutcome(@Nonnull final String key, @Nonnull final String value) {
    report.put(key, value);
  }

  /**
   * The referrers of {@code store} the last run that deleted couldn't remove, as {@code <urn>
   * <aspect>}, in the order it saved them.
   */
  @Nonnull
  public List<String> previousPending(@Nonnull final String store) {
    final TreeMap<Integer, String> entries = new TreeMap<>();
    previousRecord.forEach(
        (key, value) -> {
          final Map.Entry<String, Integer> pending = RetiredRecordKeys.parsePending(key);
          if (pending != null && pending.getKey().equals(store)) {
            entries.put(pending.getValue(), value);
          }
        });
    return List.copyOf(entries.values());
  }

  /**
   * Replaces the referrers of {@code store} not yet removed with {@code entries}, as {@code <urn>
   * <aspect>}.
   *
   * @throws IllegalArgumentException for more than {@value RetiredRecordKeys#MAX_PENDING} entries
   */
  public void setPending(@Nonnull final String store, @Nonnull final List<String> entries) {
    if (entries.size() > RetiredRecordKeys.MAX_PENDING) {
      throw new IllegalArgumentException(
          "At most " + RetiredRecordKeys.MAX_PENDING + " pending entries, got " + entries.size());
    }
    report
        .keySet()
        .removeIf(
            key -> {
              final Map.Entry<String, Integer> pending = RetiredRecordKeys.parsePending(key);
              return pending != null && pending.getKey().equals(store);
            });
    for (int i = 0; i < entries.size(); i++) {
      report.put(RetiredRecordKeys.pending(store, i), entries.get(i));
    }
  }

  /** Whether the report lists a referrer not yet removed, in any store. */
  public boolean hasPending() {
    return report.keySet().stream().anyMatch(key -> RetiredRecordKeys.parsePending(key) != null);
  }

  @Nonnull
  public Map<String, String> getReport() {
    return Collections.unmodifiableMap(report);
  }
}
