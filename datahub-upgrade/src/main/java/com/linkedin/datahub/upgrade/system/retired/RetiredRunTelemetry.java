package com.linkedin.datahub.upgrade.system.retired;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.upgrade.RetiredCleanupReport;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Turns one cleanup run's tombstone records into Micrometer metrics and one JSON log line per
 * tombstone and per run. {@link DeleteRetiredEntitiesStep} calls it after each tombstone and at the
 * end of the run; nothing else logs a summary.
 *
 * <h2>Metrics</h2>
 *
 * <ul>
 *   <li>{@value #ITEMS_METRIC}, a counter: each {@code count.<store>.<outcome>} of each record is
 *       added to it, tagged {@code tombstone}, {@code store}, {@code outcome} and {@code mode}.
 *   <li>{@value #TOMBSTONES_METRIC}, a counter: one per tombstone processed, tagged {@code
 *       tombstone}, {@code status} (the record's status), {@code cleanupStatus} (the report's
 *       status) and {@code mode}.
 *   <li>{@value #FULL_TABLE_SCANS_METRIC}, a counter: one per store whose record says {@code
 *       <store>.urnScan=fullTable}, so every batch read the whole table, tagged {@code tombstone},
 *       {@code store} and {@code mode}.
 *   <li>{@value #DURATION_METRIC}, a timer: the run, from taking the lock to the last tombstone,
 *       tagged {@code mode}.
 * </ul>
 *
 * <p>{@code mode} is {@value #MODE_DELETE} or {@value #MODE_REPORT_ONLY}.
 *
 * <h2>Log lines</h2>
 *
 * <p>Each line is one JSON object at INFO, so a log pipeline parses it with a JSON parser; values
 * such as reasons and urns hold spaces, commas and {@code =}, which key=value pairs would have to
 * quote. The {@code event} field tells the lines apart: {@value #TOMBSTONE_EVENT}, {@value
 * #REPORT_EVENT} (the tombstone's typed report, as saved next to its record) and {@value
 * #RUN_EVENT}.
 *
 * <p>A tombstone line stays under {@value #MAX_LINE_LENGTH} characters, so a container runtime
 * doesn't split it: if it would be longer it holds no samples, store reasons or errors, and says
 * {@code "truncated":true}. Counts are always kept; there is one per store and outcome, and the
 * stores are fixed in code. The full findings stay in the record.
 *
 * <p>Never throws: a metric or line that can't be made is logged as a warning, and the run carries
 * on.
 */
@Slf4j
final class RetiredRunTelemetry {

  static final String ITEMS_METRIC = "datahub.system_update.delete_retired_entities.items";
  static final String TOMBSTONES_METRIC =
      "datahub.system_update.delete_retired_entities.tombstones";
  static final String FULL_TABLE_SCANS_METRIC =
      "datahub.system_update.delete_retired_entities.full_table_scans";
  static final String DURATION_METRIC = "datahub.system_update.delete_retired_entities.duration";

  static final String TOMBSTONE_EVENT = "delete-retired-entities.tombstone";
  static final String RUN_EVENT = "delete-retired-entities.run";
  static final String REPORT_EVENT = "delete-retired-entities.report";

  static final String MODE_DELETE = "delete";
  static final String MODE_REPORT_ONLY = "reportOnly";

  /** Samples a tombstone line shows per store, at most; the record keeps up to 100. */
  static final int MAX_LOGGED_SAMPLES = 3;

  /**
   * Longest tombstone line. Container runtimes split lines longer than 16 KiB, and a JSON log
   * layout escapes the quotes again, so this leaves room for both.
   */
  static final int MAX_LINE_LENGTH = 8_000;

  /** Reported for a record without a status. The step always writes one, so this means a bug. */
  static final String UNKNOWN_STATUS = "UNKNOWN";

  private static final ObjectMapper JSON = new ObjectMapper();

  @Nullable private final MetricUtils metricUtils;
  private final String runId;
  private final String mode;
  private final int tombstones;
  private final long startNanos;
  private final Map<String, Integer> statuses = new LinkedHashMap<>();
  private final Map<String, Map<Outcome, Long>> totals = new LinkedHashMap<>();

  /**
   * @param metricUtils null when the run has none, such as in some tests; the log lines still go
   *     out
   * @param tombstones how many tombstones the run has to work through
   * @param startNanos {@link System#nanoTime()} when the run took the lock
   */
  RetiredRunTelemetry(
      @Nullable final MetricUtils metricUtils,
      @Nonnull final String runId,
      final boolean reportOnly,
      final int tombstones,
      final long startNanos) {
    this.metricUtils = metricUtils;
    this.runId = runId;
    this.mode = reportOnly ? MODE_REPORT_ONLY : MODE_DELETE;
    this.tombstones = tombstones;
    this.startNanos = startNanos;
  }

  /**
   * Reports a tombstone whose record is complete: metrics, its lines, and the run's totals.
   *
   * @param report the typed report the step built from the record
   */
  void tombstoneFinished(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final RetiredCleanupReport report) {
    final String tombstone = run.getTombstone().key();
    // A run that deletes still only reports the tombstones it may not delete yet.
    final String mode = run.isReportOnly() ? MODE_REPORT_ONLY : MODE_DELETE;
    try {
      final Map<String, String> record = run.getReport();
      final List<RetiredRecordStore> stores = RetiredRecordStore.readAll(record, tombstone);
      final String status =
          record.getOrDefault(DeleteRetiredEntitiesStep.STATUS_KEY, UNKNOWN_STATUS);
      statuses.merge(status, 1, Integer::sum);
      for (RetiredRecordStore store : stores) {
        store
            .counts()
            .forEach(
                (outcome, count) -> {
                  totals
                      .computeIfAbsent(store.store(), s -> new EnumMap<>(Outcome.class))
                      .merge(outcome, count, Long::sum);
                  if (metricUtils != null) {
                    metricUtils.incrementMicrometer(
                        ITEMS_METRIC,
                        count,
                        "tombstone",
                        tombstone,
                        "store",
                        store.store(),
                        "outcome",
                        outcome.key(),
                        "mode",
                        mode);
                  }
                });
      }
      // Read from the record, not the stores: a report-only run that can't count the rows writes
      // no count, so that store has no entry in the stores.
      final String urnScanSuffix = "." + DeleteRetiredRowsHandler.URN_SCAN_KEY;
      for (Map.Entry<String, String> entry : record.entrySet()) {
        final String key = entry.getKey();
        if (metricUtils != null
            && key.endsWith(urnScanSuffix)
            && DeleteRetiredRowsHandler.FULL_TABLE_URN_SCAN.equals(entry.getValue())) {
          metricUtils.incrementMicrometer(
              FULL_TABLE_SCANS_METRIC,
              1,
              "tombstone",
              tombstone,
              "store",
              key.substring(0, key.length() - urnScanSuffix.length()),
              "mode",
              mode);
        }
      }
      if (metricUtils != null) {
        metricUtils.incrementMicrometer(
            TOMBSTONES_METRIC,
            1,
            "tombstone",
            tombstone,
            "status",
            status,
            "cleanupStatus",
            report.getStatus().name(),
            "mode",
            mode);
      }
      log.info("{}", tombstoneLine(runId, mode, tombstone, record, stores));
      log.info("{}", reportLine(runId, report));
    } catch (RuntimeException | JsonProcessingException e) {
      // Reporting must never change what the cleanup does or the step's result.
      log.warn(
          "{}: couldn't report tombstone {} as metrics and a log line",
          DeleteRetiredEntitiesStep.STEP_ID,
          tombstone,
          e);
    }
  }

  /**
   * Reports the run: its duration and its line.
   *
   * @param lockLost whether the run stopped because it lost the lock; the tombstone it stopped at,
   *     and the ones after it, are then in no status
   * @param endNanos {@link System#nanoTime()} when the run stopped
   */
  void runFinished(final boolean lockLost, final long endNanos) {
    try {
      final long durationNanos = Math.max(0, endNanos - startNanos);
      if (metricUtils != null) {
        metricUtils.recordTimer(DURATION_METRIC, durationNanos, "mode", mode);
      }
      log.info(
          "{}",
          runLine(
              runId,
              mode,
              tombstones,
              statuses,
              lockLost,
              TimeUnit.NANOSECONDS.toMillis(durationNanos),
              totals));
    } catch (RuntimeException | JsonProcessingException e) {
      log.warn(
          "{}: couldn't report run {} as metrics and a log line",
          DeleteRetiredEntitiesStep.STEP_ID,
          runId,
          e);
    }
  }

  /** The {@value #REPORT_EVENT} line: the report's fields, after the event and the run id. */
  @Nonnull
  static String reportLine(@Nonnull final String runId, @Nonnull final RetiredCleanupReport report)
      throws JsonProcessingException {
    final Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("event", REPORT_EVENT);
    payload.put("runId", runId);
    payload.putAll(report.data());
    return JSON.writeValueAsString(payload);
  }

  /**
   * One tombstone's line: the run, mode, status, the registry files that retire it, why it was
   * skipped or failed, and per store its level, counts, the first {@value #MAX_LOGGED_SAMPLES}
   * samples, and why it didn't look or failed.
   */
  @Nonnull
  static String tombstoneLine(
      @Nonnull final String runId,
      @Nonnull final String mode,
      @Nonnull final String tombstone,
      @Nonnull final Map<String, String> record,
      @Nonnull final List<RetiredRecordStore> stores)
      throws JsonProcessingException {
    final String line =
        JSON.writeValueAsString(tombstonePayload(runId, mode, tombstone, record, stores, true));
    return line.length() <= MAX_LINE_LENGTH
        ? line
        : JSON.writeValueAsString(tombstonePayload(runId, mode, tombstone, record, stores, false));
  }

  @Nonnull
  private static Map<String, Object> tombstonePayload(
      @Nonnull final String runId,
      @Nonnull final String mode,
      @Nonnull final String tombstone,
      @Nonnull final Map<String, String> record,
      @Nonnull final List<RetiredRecordStore> stores,
      final boolean full) {
    final Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("event", TOMBSTONE_EVENT);
    payload.put("runId", runId);
    payload.put("tombstone", tombstone);
    payload.put("mode", mode);
    payload.put(
        DeleteRetiredEntitiesStep.STATUS_KEY,
        record.getOrDefault(DeleteRetiredEntitiesStep.STATUS_KEY, UNKNOWN_STATUS));
    final String origins = record.get(DeleteRetiredEntitiesStep.ORIGINS_KEY);
    if (origins != null) {
      payload.put(
          DeleteRetiredEntitiesStep.ORIGINS_KEY,
          List.of(
              (full ? origins : RetiredRecordKeys.cut(origins))
                  .split(DeleteRetiredEntitiesStep.ORIGINS_SEPARATOR)));
    }
    for (String key :
        List.of(
            DeleteRetiredEntitiesStep.REASON_KEY,
            DeleteRetiredEntitiesStep.FAILED_CHECK_KEY,
            DeleteRetiredEntitiesStep.FAILED_HANDLER_KEY,
            DeleteRetiredEntitiesStep.ERROR_KEY)) {
      final String value = record.get(key);
      if (value != null) {
        payload.put(key, RetiredRecordKeys.cut(value));
      }
    }
    if (!full) {
      payload.put("truncated", true);
    }
    final Map<String, Object> storeEntries = new LinkedHashMap<>();
    for (RetiredRecordStore store : stores) {
      final Map<String, Object> entry = storeEntry(store, full);
      if (!entry.isEmpty()) {
        storeEntries.put(store.store(), entry);
      }
    }
    payload.put("stores", storeEntries);
    return payload;
  }

  @Nonnull
  private static Map<String, Object> storeEntry(
      @Nonnull final RetiredRecordStore store, final boolean full) {
    final Map<String, Object> entry = new LinkedHashMap<>();
    if (store.level() != null) {
      entry.put(RetiredRecordKeys.LEVEL, store.level());
    }
    if (store.fix() != null) {
      entry.put(RetiredRecordKeys.FIX, store.fix());
    }
    store.counts().forEach((outcome, count) -> entry.put(outcome.key(), count));
    if (full && store.skipReason() != null) {
      entry.put(RetiredRecordKeys.SKIP_REASON, RetiredRecordKeys.cut(store.skipReason()));
    }
    if (full && store.error() != null) {
      entry.put(RetiredRecordKeys.ERROR, RetiredRecordKeys.cut(store.error()));
    }
    final List<Map<String, String>> samples = new ArrayList<>();
    for (RetiredReferenceFindings.Sample sample :
        store
            .samples()
            .subList(0, full ? Math.min(MAX_LOGGED_SAMPLES, store.samples().size()) : 0)) {
      final Map<String, String> logged = new LinkedHashMap<>();
      logged.put("urn", RetiredRecordKeys.cut(sample.urn()));
      if (sample.field() != null) {
        logged.put(RetiredRecordKeys.FIELD, RetiredRecordKeys.cut(sample.field()));
      }
      samples.add(logged);
    }
    if (!samples.isEmpty()) {
      entry.put("samples", samples);
    }
    return entry;
  }

  /**
   * The run's line: its mode, how many tombstones it had, how many ended in each status, whether it
   * lost the lock, how long it took, and every count summed per store and outcome.
   */
  @Nonnull
  static String runLine(
      @Nonnull final String runId,
      @Nonnull final String mode,
      final int tombstones,
      @Nonnull final Map<String, Integer> statuses,
      final boolean lockLost,
      final long durationMs,
      @Nonnull final Map<String, Map<Outcome, Long>> totals)
      throws JsonProcessingException {
    final Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("event", RUN_EVENT);
    payload.put("runId", runId);
    payload.put("mode", mode);
    payload.put("tombstones", tombstones);
    payload.put("statuses", statuses);
    payload.put("lockLost", lockLost);
    payload.put("durationMs", durationMs);
    final Map<String, Map<String, Long>> storeTotals = new LinkedHashMap<>();
    totals.forEach(
        (store, counts) -> {
          final Map<String, Long> byOutcome = new LinkedHashMap<>();
          counts.forEach((outcome, count) -> byOutcome.put(outcome.key(), count));
          storeTotals.put(store, byOutcome);
        });
    payload.put("totals", storeTotals);
    return JSON.writeValueAsString(payload);
  }
}
