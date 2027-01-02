package com.linkedin.datahub.upgrade.system.retired;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Turns the record of a report-only run of a tombstone into the pre-upgrade analysis report: what
 * the cleanup deletes on its own, and what an admin or support has to remove first. One JSON line
 * per tombstone and one for the run, so a pipeline can read them from the job's log.
 *
 * <ul>
 *   <li>safeToDelete.ownData: stores without a level, which are the type's or aspect's own data;
 *   <li>safeToDelete.dependentRecords: DELETE-level stores, records that exist only for the type;
 *   <li>safeToDelete.editedReferences: WARN-level stores, references the cleanup removes itself;
 *   <li>needsAdmin: STOP-level stores, references that stop the cleanup until an admin deletes
 *       their records in the UI;
 *   <li>needsSupport: SUPPORT-level stores, references the cleanup can't remove safely and no UI
 *       deletes. They are left in place and don't stop the cleanup; support can tidy them through
 *       the API;
 *   <li>notLookedUp: stores that weren't read, with the reason, and stores with a level this
 *       release doesn't know. For an aspect tombstone most reference places are in this list, since
 *       they can't name a search field.
 * </ul>
 *
 * <p>A tombstone's verdict is the first that applies:
 *
 * <ul>
 *   <li>NEEDS_ADMIN: it has a needsAdmin reference;
 *   <li>INCOMPLETE: a check or handler couldn't finish or skipped the tombstone, a store has a
 *       level this release doesn't know, or the cleanup history couldn't be read, so the counts or
 *       the decision may be wrong;
 *   <li>WAITING: the upgrade doesn't delete it yet; {@code waitReason} says why and {@code
 *       deleteAfterRelease} names the release after which an upgrade can delete it;
 *   <li>SAFE_TO_DELETE: nothing stops the upgrade from deleting it. The analysis doesn't read the
 *       cleanup's on/off setting or its pause list, so the upgrade deletes it only when the cleanup
 *       is on and the tombstone isn't paused.
 * </ul>
 *
 * <p>A tombstone that settled has a line with the verdict SETTLED and nothing else, since the
 * cleanup skips it. The run's verdict is NEEDS_ADMIN, then INCOMPLETE, then SAFE_TO_DELETE.
 *
 * <p>Only needsAdmin and needsSupport stores list records: up to {@value
 * RetiredRecordKeys#MAX_SAMPLES} each, and up to {@value RetiredRecordKeys#MAX_RECORD_SAMPLES} per
 * tombstone. Every store has {@code found}, the full count.
 */
final class PreUpgradeCleanupAnalysisReport {

  static final String TOMBSTONE_EVENT = "pre-upgrade-cleanup-analysis.tombstone";
  static final String RUN_EVENT = "pre-upgrade-cleanup-analysis.run";

  static final String NEEDS_ADMIN = "NEEDS_ADMIN";
  static final String INCOMPLETE = "INCOMPLETE";
  static final String WAITING = "WAITING";
  static final String SAFE_TO_DELETE = "SAFE_TO_DELETE";
  static final String SETTLED = "SETTLED";

  private static final ObjectMapper JSON = new ObjectMapper();

  private final String runId;
  private int tombstones;
  private int tombstonesNeedingAdmin;
  private int tombstonesWaiting;
  private int tombstonesSettled;
  private long needsAdminTotal;
  private long needsSupportTotal;
  private long safeTotal;

  PreUpgradeCleanupAnalysisReport(@Nonnull final String runId) {
    this.runId = runId;
  }

  /** Whether the run's record has a store whose level this release doesn't know. */
  static boolean hasUnknownLevel(@Nonnull final RetiredTombstoneRun run) {
    for (RetiredRecordStore store :
        RetiredRecordStore.readAll(run.getReport(), run.getTombstone().key())) {
      if (store.level() != null
          && Arrays.stream(RetiredReferenceLookup.Level.values())
              .noneMatch(level -> level.name().equals(store.level()))) {
        return true;
      }
    }
    return false;
  }

  /** The line of a tombstone that settled, which the cleanup skips. */
  @Nonnull
  String settledLine(@Nonnull final RetiredTombstone tombstone, @Nonnull final String release) {
    tombstones++;
    tombstonesSettled++;
    final Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("event", TOMBSTONE_EVENT);
    payload.put("runId", runId);
    payload.put("tombstone", tombstone.key());
    payload.put("origins", tombstone.origins());
    payload.put("verdict", SETTLED);
    payload.put("settledInRelease", release);
    return write(payload);
  }

  /**
   * The tombstone's report line.
   *
   * @param incomplete whether a check or handler couldn't finish, or the history couldn't be read
   * @param waitReason why the upgrade doesn't delete the tombstone yet; null when it does
   * @param deleteAfterRelease the release after which an upgrade can delete it, null when unknown
   */
  @Nonnull
  String tombstoneLine(
      @Nonnull final RetiredTombstoneRun run,
      final boolean incomplete,
      @Nullable final String waitReason,
      @Nullable final String deleteAfterRelease) {
    final String tombstone = run.getTombstone().key();
    final Map<String, String> record = run.getReport();
    final Map<String, Object> ownData = new LinkedHashMap<>();
    final Map<String, Object> dependentRecords = new LinkedHashMap<>();
    final Map<String, Object> editedReferences = new LinkedHashMap<>();
    final Map<String, Object> needsAdmin = new LinkedHashMap<>();
    final Map<String, Object> needsSupport = new LinkedHashMap<>();
    final Map<String, Object> notLookedUp = new LinkedHashMap<>();
    long admin = 0;
    long support = 0;
    long safe = 0;
    for (RetiredRecordStore store : RetiredRecordStore.readAll(record, tombstone)) {
      final long found = store.counts().getOrDefault(Outcome.FOUND, 0L);
      final long failed = store.counts().getOrDefault(Outcome.FAILED, 0L);
      if (store.skipReason() != null || store.error() != null || failed > 0) {
        final Map<String, Object> entry = new LinkedHashMap<>();
        if (store.skipReason() != null) {
          entry.put("skipReason", store.skipReason());
        }
        if (store.error() != null) {
          entry.put("error", store.error());
        }
        if (failed > 0) {
          entry.put("unreadable", failed);
        }
        notLookedUp.put(store.store(), entry);
      }
      if (found == 0) {
        continue;
      }
      final Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("found", found);
      if (store.fix() != null) {
        entry.put("fix", store.fix());
      }
      final List<Map<String, String>> samples = new ArrayList<>();
      for (RetiredReferenceFindings.Sample sample : store.samples()) {
        final Map<String, String> s = new LinkedHashMap<>();
        s.put("urn", sample.urn());
        if (sample.field() != null) {
          s.put("field", sample.field());
        }
        samples.add(s);
      }
      if (!samples.isEmpty()) {
        entry.put("records", samples);
      }
      if (store.level() == null) {
        ownData.put(store.store(), entry);
        safe += found;
      } else if (RetiredReferenceLookup.Level.STOP.name().equals(store.level())) {
        needsAdmin.put(store.store(), entry);
        admin += found;
      } else if (RetiredReferenceLookup.Level.SUPPORT.name().equals(store.level())) {
        needsSupport.put(store.store(), entry);
        support += found;
      } else if (RetiredReferenceLookup.Level.DELETE.name().equals(store.level())) {
        dependentRecords.put(store.store(), entry);
        safe += found;
      } else if (RetiredReferenceLookup.Level.WARN.name().equals(store.level())) {
        editedReferences.put(store.store(), entry);
        safe += found;
      } else {
        // A level this release doesn't know, such as one a newer release wrote: not counted as
        // safe, and the step reports the tombstone incomplete (see unknownLevels).
        entry.put("unknownLevel", store.level());
        notLookedUp.put(store.store(), entry);
      }
    }
    tombstones++;
    needsAdminTotal += admin;
    needsSupportTotal += support;
    safeTotal += safe;
    final String verdict;
    if (admin > 0) {
      tombstonesNeedingAdmin++;
      verdict = NEEDS_ADMIN;
    } else if (incomplete) {
      verdict = INCOMPLETE;
    } else if (waitReason != null) {
      tombstonesWaiting++;
      verdict = WAITING;
    } else {
      verdict = SAFE_TO_DELETE;
    }
    final Map<String, Object> safeToDelete = new LinkedHashMap<>();
    safeToDelete.put("ownData", ownData);
    safeToDelete.put("dependentRecords", dependentRecords);
    safeToDelete.put("editedReferences", editedReferences);
    final Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("event", TOMBSTONE_EVENT);
    payload.put("runId", runId);
    payload.put("tombstone", tombstone);
    // Names the source that adds the tombstone, so a plugin retiring a name it doesn't own shows
    // up before the upgrade rather than in the cleanup's record after it.
    payload.put("origins", run.getTombstone().origins());
    payload.put(
        "analysisStatus", record.getOrDefault(DeleteRetiredEntitiesStep.STATUS_KEY, "UNKNOWN"));
    payload.put("verdict", verdict);
    if (waitReason != null) {
      payload.put("waitReason", waitReason);
    }
    if (deleteAfterRelease != null) {
      payload.put("deleteAfterRelease", deleteAfterRelease);
    }
    payload.put("safeToDelete", safeToDelete);
    payload.put("needsAdmin", needsAdmin);
    payload.put("needsSupport", needsSupport);
    payload.put("notLookedUp", notLookedUp);
    for (String key :
        List.of(
            DeleteRetiredEntitiesStep.REASON_KEY,
            DeleteRetiredEntitiesStep.FAILED_CHECK_KEY,
            DeleteRetiredEntitiesStep.FAILED_HANDLER_KEY,
            DeleteRetiredEntitiesStep.ERROR_KEY)) {
      if (record.get(key) != null) {
        payload.put(key, record.get(key));
      }
    }
    return write(payload);
  }

  /**
   * The run's summary line.
   *
   * @param incomplete whether a check or handler couldn't finish for some tombstone
   */
  @Nonnull
  String runLine(final boolean incomplete) {
    final Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("event", RUN_EVENT);
    payload.put("runId", runId);
    payload.put("tombstones", tombstones);
    payload.put("tombstonesNeedingAdmin", tombstonesNeedingAdmin);
    payload.put("tombstonesWaiting", tombstonesWaiting);
    payload.put("tombstonesSettled", tombstonesSettled);
    payload.put("safeToDeleteItems", safeTotal);
    payload.put("needsAdminItems", needsAdminTotal);
    payload.put("needsSupportItems", needsSupportTotal);
    payload.put("incomplete", incomplete);
    final String verdict;
    if (tombstonesNeedingAdmin > 0) {
      verdict = NEEDS_ADMIN;
    } else if (incomplete) {
      verdict = INCOMPLETE;
    } else {
      verdict = SAFE_TO_DELETE;
    }
    payload.put("verdict", verdict);
    return write(payload);
  }

  @Nonnull
  private static String write(@Nonnull final Map<String, Object> payload) {
    try {
      return JSON.writeValueAsString(payload);
    } catch (JsonProcessingException e) {
      return "{\"event\":\"" + payload.get("event") + "\",\"error\":\"" + e.getMessage() + "\"}";
    }
  }
}
