package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.slf4j.LoggerFactory;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredRunTelemetryTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);
  private static final RetiredTombstone OLD_ASPECT =
      RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of());

  private SimpleMeterRegistry registry;
  private Logger logger;
  private ListAppender<ILoggingEvent> appender;

  @BeforeMethod
  public void setup() {
    registry = new SimpleMeterRegistry();
    logger = (Logger) LoggerFactory.getLogger(RetiredRunTelemetry.class);
    logger.setLevel(Level.INFO);
    appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
  }

  @AfterMethod
  public void tearDown() {
    logger.detachAppender(appender);
    logger.setLevel(null);
  }

  @Test
  public void testEachCountIsAddedToACounterTaggedByTombstoneStoreOutcomeAndMode() {
    RetiredRunTelemetry telemetry = telemetry(false);

    finish(
        telemetry,
        finished(
            false, CONSTRAINT, "DONE", Map.of("count.rows.found", "5", "count.rows.deleted", "5")));
    finish(
        telemetry,
        finished(
            false, OLD_ASPECT, "DONE", Map.of("count.rows.deleted", "3", "count.rows.found", "x")));

    assertEquals(items("constraint", "rows", "found", "delete"), 5.0);
    assertEquals(items("constraint", "rows", "deleted", "delete"), 5.0);
    assertEquals(items("dataset.oldAspect", "rows", "deleted", "delete"), 3.0);
    assertNull(
        registry
            .find(RetiredRunTelemetry.ITEMS_METRIC)
            .tags("tombstone", "dataset.oldAspect", "outcome", "found")
            .counter(),
        "a bad value adds nothing");
    assertEquals(
        registry
            .get(RetiredRunTelemetry.TOMBSTONES_METRIC)
            .tags("tombstone", "constraint", "status", "DONE", "mode", "delete")
            .counter()
            .count(),
        1.0);
  }

  @Test
  public void testAFullTableScanIsCountedForAStoreWithNoCount() {
    // A report-only run that can't count the rows writes only why, and no count.
    RetiredRunTelemetry telemetry = telemetry(false);

    finish(
        telemetry,
        finished(
            false,
            CONSTRAINT,
            "REPORTED",
            Map.of(
                "rows.notCountedReason",
                "the urn column's collation",
                "rows.urnScan",
                DeleteRetiredRowsHandler.FULL_TABLE_URN_SCAN)));

    assertEquals(
        registry
            .get(RetiredRunTelemetry.FULL_TABLE_SCANS_METRIC)
            .tags("tombstone", "constraint", "store", "rows", "mode", "delete")
            .counter()
            .count(),
        1.0);
  }

  @Test
  public void testFullTableUrnScansAreCountedPerStore() {
    RetiredRunTelemetry telemetry = telemetry(false);

    finish(
        telemetry,
        finished(
            false,
            CONSTRAINT,
            "DONE",
            Map.of(
                "count.rows.deleted", "4",
                "rows.urnScan", DeleteRetiredRowsHandler.FULL_TABLE_URN_SCAN,
                "count.searchDocuments.deleted", "2")));

    assertEquals(
        registry
            .get(RetiredRunTelemetry.FULL_TABLE_SCANS_METRIC)
            .tags("tombstone", "constraint", "store", "rows", "mode", "delete")
            .counter()
            .count(),
        1.0);
    assertNull(
        registry
            .find(RetiredRunTelemetry.FULL_TABLE_SCANS_METRIC)
            .tags("store", "searchDocuments")
            .counter(),
        "a store that used the index isn't counted");
  }

  @Test
  public void testTombstoneLineHoldsStatusReasonCountsLevelAndTheFirstSamples() throws Exception {
    Map<String, String> record = new LinkedHashMap<>();
    record.put("origins", "core, plugin acme 1.2.0");
    record.put("reason", "referenceLookups: references found: savedViews=5");
    record.put("count.savedViews.found", "5");
    record.put("count.savedViews.failed", "0");
    record.put("savedViews.level", "STOP");
    for (int i = 0; i < 5; i++) {
      record.put("savedViews.sample." + i, "urn:li:dataHubView:v" + i);
      record.put("savedViews.sample." + i + ".field", "dataHubViewInfo.definition.entityTypes");
    }
    record.put("graphEdges.skipReason", "not on Elasticsearch");
    RetiredRunTelemetry telemetry = telemetry(false);

    finish(telemetry, finished(false, CONSTRAINT, "SKIPPED", record));

    JsonNode line = onlyLine(RetiredRunTelemetry.TOMBSTONE_EVENT);
    assertEquals(line.get("runId").asText(), "run-1");
    assertEquals(line.get("tombstone").asText(), "constraint");
    assertEquals(line.get("mode").asText(), "delete");
    assertEquals(line.get("status").asText(), "SKIPPED");
    assertEquals(line.get("origins").size(), 2);
    assertEquals(line.get("origins").get(0).asText(), "core");
    assertEquals(line.get("origins").get(1).asText(), "plugin acme 1.2.0");
    assertEquals(line.get("reason").asText(), "referenceLookups: references found: savedViews=5");
    assertFalse(line.has("truncated"));
    JsonNode views = line.get("stores").get("savedViews");
    assertEquals(views.get("level").asText(), "STOP");
    assertEquals(views.get("found").asLong(), 5);
    assertEquals(views.get("failed").asLong(), 0);
    assertEquals(views.get("samples").size(), RetiredRunTelemetry.MAX_LOGGED_SAMPLES);
    assertEquals(views.get("samples").get(0).get("urn").asText(), "urn:li:dataHubView:v0");
    assertEquals(
        views.get("samples").get(0).get("field").asText(),
        "dataHubViewInfo.definition.entityTypes");
    assertEquals(
        line.get("stores").get("graphEdges").get("skipReason").asText(), "not on Elasticsearch");
  }

  @Test
  public void testTombstoneLineDropsSamplesAndReasonsToStayBounded() throws Exception {
    Map<String, String> record = new LinkedHashMap<>();
    String longUrn = "urn:li:dataHubView:" + "x".repeat(RetiredRecordKeys.MAX_VALUE_LENGTH);
    for (int store = 0; store < 12; store++) {
      String name = "lookup" + store;
      record.put("count." + name + ".found", "100");
      record.put(name + ".level", "STOP");
      record.put(name + ".error", "e".repeat(RetiredRecordKeys.MAX_VALUE_LENGTH));
      for (int i = 0; i < 3; i++) {
        record.put(name + ".sample." + i, longUrn);
        record.put(name + ".sample." + i + ".field", longUrn);
      }
    }
    List<RetiredRecordStore> stores = RetiredRecordStore.readAll(record, "constraint");

    String text =
        RetiredRunTelemetry.tombstoneLine(
            "run-1", RetiredRunTelemetry.MODE_DELETE, "constraint", record, stores);

    assertTrue(text.length() <= RetiredRunTelemetry.MAX_LINE_LENGTH, "length " + text.length());
    JsonNode line = JSON.readTree(text);
    assertTrue(line.get("truncated").asBoolean());
    JsonNode lookup = line.get("stores").get("lookup11");
    assertEquals(lookup.get("found").asLong(), 100);
    assertEquals(lookup.get("level").asText(), "STOP");
    assertFalse(lookup.has("samples"));
    assertFalse(lookup.has("error"));
  }

  @Test
  public void testRunLineCountsStatusesAndSumsEachStoreAndOutcome() throws Exception {
    RetiredRunTelemetry telemetry =
        new RetiredRunTelemetry(
            MetricUtils.builder().registry(registry).build(),
            "run-1",
            true,
            3,
            TimeUnit.MILLISECONDS.toNanos(1_000));
    finish(
        telemetry,
        finished(
            true,
            CONSTRAINT,
            "REPORTED",
            Map.of("count.rows.found", "5", "count.policies.found", "0")));
    finish(telemetry, finished(true, OLD_ASPECT, "REPORTED", Map.of("count.rows.found", "3")));

    telemetry.runFinished(true, TimeUnit.MILLISECONDS.toNanos(3_500));

    JsonNode line = onlyLine(RetiredRunTelemetry.RUN_EVENT);
    assertEquals(line.get("runId").asText(), "run-1");
    assertEquals(line.get("mode").asText(), "reportOnly");
    assertEquals(
        registry
            .get(RetiredRunTelemetry.TOMBSTONES_METRIC)
            .tags("mode", "reportOnly")
            .counters()
            .stream()
            .mapToDouble(Counter::count)
            .sum(),
        2.0);
    assertEquals(line.get("tombstones").asInt(), 3);
    assertEquals(JSON.convertValue(line.get("statuses"), Map.class), Map.of("REPORTED", 2));
    assertTrue(line.get("lockLost").asBoolean());
    assertEquals(line.get("durationMs").asLong(), 2_500);
    assertEquals(line.get("totals").get("rows").get("found").asLong(), 8);
    assertEquals(line.get("totals").get("policies").get("found").asLong(), 0);
    Timer duration =
        registry.get(RetiredRunTelemetry.DURATION_METRIC).tags("mode", "reportOnly").timer();
    assertEquals(duration.totalTime(TimeUnit.MILLISECONDS), 2_500.0);
  }

  @Test
  public void testTheTombstoneCounterIsTaggedWithTheReportStatus() {
    finish(telemetry(false), finished(false, CONSTRAINT, "REFERENCES_LEFT", Map.of()));

    assertEquals(
        registry
            .get(RetiredRunTelemetry.TOMBSTONES_METRIC)
            .tags("status", "REFERENCES_LEFT", "cleanupStatus", "DELETED")
            .counter()
            .count(),
        1.0);
  }

  @Test
  public void testReportLineHoldsTheTypedReport() {
    finish(
        telemetry(false),
        finished(
            false,
            CONSTRAINT,
            "DONE",
            Map.of(
                "count.rows.deleted", "4",
                "count.usageTopUsers.skipped", "2",
                "usageTopUsers.level", "WARN")));

    JsonNode line = onlyLine(RetiredRunTelemetry.REPORT_EVENT);
    assertEquals(line.get("runId").asText(), "run-1");
    assertEquals(line.get("tombstone").asText(), "constraint");
    assertEquals(line.get("status").asText(), "DELETED");
    assertEquals(line.get("runResult").asText(), "DONE");
    assertEquals(line.get("leftToExpire").asLong(), 2);
    JsonNode rows = null;
    for (JsonNode store : line.get("stores")) {
      if (store.get("store").asText().equals("rows")) {
        rows = store;
      }
    }
    assertEquals(rows.get("deleted").asLong(), 4);
  }

  @Test
  public void testWithoutMetricsTheLinesStillGoOut() {
    RetiredRunTelemetry telemetry = new RetiredRunTelemetry(null, "run-1", false, 1, 0);

    finish(telemetry, finished(false, CONSTRAINT, "DONE", Map.of("count.rows.deleted", "1")));
    telemetry.runFinished(false, 0);

    assertEquals(onlyLine(RetiredRunTelemetry.TOMBSTONE_EVENT).get("status").asText(), "DONE");
    assertEquals(onlyLine(RetiredRunTelemetry.RUN_EVENT).get("statuses").get("DONE").asInt(), 1);
  }

  private RetiredRunTelemetry telemetry(boolean reportOnly) {
    return new RetiredRunTelemetry(
        MetricUtils.builder().registry(registry).build(), "run-1", reportOnly, 2, 0);
  }

  private static RetiredTombstoneRun finished(
      boolean reportOnly, RetiredTombstone tombstone, String status, Map<String, String> record) {
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(OP_CONTEXT, "run-1", tombstone, reportOnly, Map.of(), () -> true);
    record.forEach(run::recordOutcome);
    run.recordOutcome(DeleteRetiredEntitiesStep.STATUS_KEY, status);
    run.recordOutcome(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY, "DELETED");
    return run;
  }

  private static void finish(RetiredRunTelemetry telemetry, RetiredTombstoneRun run) {
    telemetry.tombstoneFinished(
        run,
        RetiredCleanupReports.of(
            run.getTombstone(),
            run.getReport(),
            RetiredRecordStore.readAll(run.getReport(), run.getTombstone().key()),
            run.isReportOnly()));
  }

  private double items(String tombstone, String store, String outcome, String mode) {
    Counter counter =
        registry
            .get(RetiredRunTelemetry.ITEMS_METRIC)
            .tags("tombstone", tombstone, "store", store, "outcome", outcome, "mode", mode)
            .counter();
    return counter.count();
  }

  private JsonNode onlyLine(String event) {
    List<JsonNode> lines =
        appender.list.stream()
            .filter(e -> e.getLevel() == Level.INFO)
            .map(e -> readJson(e.getFormattedMessage()))
            .filter(line -> event.equals(line.path("event").asText()))
            .toList();
    assertEquals(lines.size(), 1, "lines for " + event);
    return lines.get(0);
  }

  private static JsonNode readJson(String text) {
    try {
      return JSON.readTree(text);
    } catch (Exception e) {
      throw new AssertionError("not JSON: " + text, e);
    }
  }
}
