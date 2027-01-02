package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.slf4j.LoggerFactory;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Report-only mode end to end, with a full set of fakes: every check, lookup and handler runs,
 * nothing but the report-only records is written, and the records, metrics and log lines show what
 * was found and nothing deleted.
 */
public class DeleteRetiredEntitiesReportOnlyTest {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String RUN_ID = "run-1";
  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);
  private static final RetiredTombstone OLD_ASPECT =
      RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of());

  private final List<String> calls = new ArrayList<>();
  private final List<String> deletes = new ArrayList<>();
  private final Map<Urn, DataHubUpgradeResult> records = new LinkedHashMap<>();
  private SimpleMeterRegistry registry;
  private EntityService<?> entityService;
  private DeleteRetiredEntitiesLock lock;
  private UpgradeContext context;
  private Logger logger;
  private ListAppender<ILoggingEvent> appender;

  @BeforeMethod
  public void setup() {
    calls.clear();
    deletes.clear();
    records.clear();
    registry = new SimpleMeterRegistry();
    OperationContext base = TestOperationContexts.systemContextNoSearchAuthorization();
    OperationContext opContext =
        base.toBuilder()
            .systemTelemetryContext(
                SystemTelemetryContext.builder()
                    .metricUtils(MetricUtils.builder().registry(registry).build())
                    .tracer(OpenTelemetry.noop().getTracer("test"))
                    .build())
            .build(base.getSystemActorContext().getAuthentication(), false);
    entityService = mock(EntityService.class);
    lock = mock(DeleteRetiredEntitiesLock.class);
    context = mock(UpgradeContext.class);
    Upgrade upgrade = mock(Upgrade.class);
    when(context.opContext()).thenReturn(opContext);
    when(context.upgrade()).thenReturn(upgrade);
    when(upgrade.id()).thenReturn("SystemUpdateNonBlocking");
    when(lock.tryAcquire(any(), eq(RUN_ID))).thenReturn(true);
    when(lock.renew(any(), eq(RUN_ID))).thenReturn(true);
    when(entityService.ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean()))
        .thenAnswer(
            invocation -> {
              MetadataChangeProposal mcp = invocation.getArgument(1);
              records.put(
                  mcp.getEntityUrn(),
                  GenericRecordUtils.deserializeAspect(
                      mcp.getAspect().getValue(),
                      mcp.getAspect().getContentType(),
                      DataHubUpgradeResult.class));
              return null;
            });
    logger = (Logger) LoggerFactory.getLogger(RetiredRunTelemetry.class);
    logger.setLevel(ch.qos.logback.classic.Level.INFO);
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
  public void testReportOnlyRunsEverythingWritesNothingAndReportsWhatItFound() throws Exception {
    List<RetiredTombstoneCheck> checks =
        List.of(
            check("rollout"),
            new RetiredReferenceLookupsCheck(
                "referenceLookups",
                List.of(
                    lookup("stopPlace", Level.STOP, 2),
                    lookup("deletePlace", Level.DELETE, 1),
                    lookup("warnPlace", Level.WARN, 3)),
                Set.of("warnPlace")));
    List<RetiredTombstoneHandler> handlers =
        List.of(wouldDelete("rows", 40), wouldDelete("searchDocuments", 38));

    UpgradeStepResult result =
        DeleteRetiredEntitiesStep.builder()
            .entityService(entityService)
            .tombstoneSource(opContext -> List.of(CONSTRAINT, OLD_ASPECT))
            .checks(checks)
            .handlers(handlers)
            .lock(lock)
            .historyStore(
                InMemoryRetiredCleanupHistoryStore.upgradedFrom(
                    "v1.0.0", "v1.1.0", List.of(CONSTRAINT, OLD_ASPECT)))
            .version("v1.1.0")
            .deletesEnabled(false)
            .deleteInCombinedJob(false)
            .pausedTombstones(RetiredTombstoneKeys.none("paused"))
            .immediateDeleteTombstones(RetiredTombstoneKeys.none("immediate"))
            .forceRescanTombstones(RetiredTombstoneKeys.none("forceRescan"))
            .runIdSupplier(() -> RUN_ID)
            .build()
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    // Every check, lookup and handler ran, even though the lookups found references; lookups run
    // only for entity types.
    assertEquals(
        calls,
        List.of(
            "rollout:constraint",
            "stopPlace:constraint",
            "deletePlace:constraint",
            "warnPlace:constraint",
            "rows:constraint",
            "searchDocuments:constraint",
            "rollout:dataset.oldAspect",
            "rows:dataset.oldAspect",
            "searchDocuments:dataset.oldAspect"));

    // Nothing was written but the report-only records.
    assertTrue(deletes.isEmpty());
    assertEquals(
        records.keySet(),
        Set.of(
            DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, true),
            DeleteRetiredEntitiesStep.recordUrn(OLD_ASPECT, true)));
    verify(entityService, times(2))
        .ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean());

    // The records hold the found counts and no deleted count.
    Map<String, String> constraint =
        records.get(DeleteRetiredEntitiesStep.recordUrn(CONSTRAINT, true)).getResult();
    assertEquals(constraint.get(DeleteRetiredEntitiesStep.STATUS_KEY), "REPORTED");
    assertEquals(constraint.get("count.stopPlace.found"), "2");
    assertEquals(constraint.get("count.deletePlace.found"), "1");
    assertEquals(constraint.get("count.warnPlace.found"), "3");
    assertEquals(constraint.get("count.rows.found"), "40");
    assertEquals(constraint.get("count.searchDocuments.found"), "38");
    for (DataHubUpgradeResult record : records.values()) {
      assertTrue(
          record.getResult().keySet().stream().noneMatch(key -> key.endsWith(".deleted")),
          record.getResult().toString());
    }

    // The metrics hold the same found counts, tagged report-only, and nothing deleted.
    assertEquals(items("constraint", "stopPlace", "found"), 2.0);
    assertEquals(items("constraint", "warnPlace", "found"), 3.0);
    assertEquals(items("constraint", "rows", "found"), 40.0);
    assertEquals(items("dataset.oldAspect", "searchDocuments", "found"), 38.0);
    assertTrue(
        registry
            .find(RetiredRunTelemetry.ITEMS_METRIC)
            .tag("outcome", Outcome.DELETED.key())
            .counters()
            .isEmpty());
    assertTrue(
        registry
            .find(RetiredRunTelemetry.ITEMS_METRIC)
            .tag("mode", RetiredRunTelemetry.MODE_DELETE)
            .counters()
            .isEmpty());
    assertEquals(
        registry
            .get(RetiredRunTelemetry.TOMBSTONES_METRIC)
            .tags("status", "REPORTED", "mode", "reportOnly")
            .counters()
            .stream()
            .mapToDouble(Counter::count)
            .sum(),
        2.0);

    // Each tombstone's typed report says the run only reported.
    List<JsonNode> all = lines();
    List<JsonNode> reportLines =
        all.stream()
            .filter(line -> RetiredRunTelemetry.REPORT_EVENT.equals(line.get("event").asText()))
            .toList();
    assertEquals(
        reportLines.stream()
            .map(line -> line.get("tombstone").asText())
            .collect(Collectors.toSet()),
        Set.of(CONSTRAINT.key(), OLD_ASPECT.key()));
    assertEquals(reportLines.size(), 2);
    for (JsonNode line : reportLines) {
      assertTrue(line.get("reportOnly").asBoolean(), line.toString());
    }

    // Both log lines hold the found counts and nothing deleted.
    List<JsonNode> lines = all.stream().filter(line -> !reportLines.contains(line)).toList();
    assertEquals(lines.size(), 3);
    JsonNode constraintLine = lines.get(0);
    assertEquals(constraintLine.get("event").asText(), RetiredRunTelemetry.TOMBSTONE_EVENT);
    assertEquals(constraintLine.get("mode").asText(), "reportOnly");
    assertEquals(constraintLine.get("status").asText(), "REPORTED");
    JsonNode stopPlace = constraintLine.get("stores").get("stopPlace");
    assertEquals(stopPlace.get("level").asText(), "STOP");
    assertEquals(stopPlace.get("found").asLong(), 2);
    assertEquals(
        stopPlace.get("samples").get(1).get("urn").asText(), "urn:li:dataHubView:stopPlace1");
    assertEquals(stopPlace.get("samples").get(1).get("field").asText(), "stopPlace.field");
    assertEquals(constraintLine.get("stores").get("deletePlace").get("level").asText(), "DELETE");
    assertEquals(constraintLine.get("stores").get("warnPlace").get("level").asText(), "WARN");
    assertEquals(constraintLine.get("stores").get("rows").get("found").asLong(), 40);
    JsonNode runLine = lines.get(2);
    assertEquals(runLine.get("event").asText(), RetiredRunTelemetry.RUN_EVENT);
    assertEquals(runLine.get("tombstones").asInt(), 2);
    assertEquals(runLine.get("statuses").get("REPORTED").asInt(), 2);
    assertFalse(runLine.get("lockLost").asBoolean());
    assertEquals(runLine.get("totals").get("rows").get("found").asLong(), 80);
    assertEquals(runLine.get("totals").get("stopPlace").get("found").asLong(), 2);
    for (JsonNode line : lines) {
      assertTrue(line.findValues(Outcome.DELETED.key()).isEmpty(), line.toString());
    }
  }

  private RetiredTombstoneCheck check(String id) {
    return new RetiredTombstoneCheck() {
      @Override
      public String id() {
        return id;
      }

      @Override
      public Optional<String> skipReason(RetiredTombstoneRun run) {
        calls.add(id + ":" + run.getTombstone().key());
        return Optional.empty();
      }
    };
  }

  private RetiredReferenceLookup lookup(String id, Level level, int references) {
    return new RetiredReferenceLookup() {
      @Override
      public String id() {
        return id;
      }

      @Override
      public List<CoveredField> coveredFields() {
        return List.of();
      }

      @Override
      public String place() {
        return id;
      }

      @Override
      public Level level() {
        return level;
      }

      @Override
      public boolean looksUpAspects() {
        return false;
      }

      @Override
      public RetiredReferenceFindings find(RetiredTombstoneRun run) {
        calls.add(id + ":" + run.getTombstone().key());
        RetiredReferenceFindings.Collector collector = RetiredReferenceFindings.collector();
        for (int i = 0; i < references; i++) {
          collector.found("urn:li:dataHubView:" + id + i, id + ".field");
        }
        return collector.build();
      }
    };
  }

  /** Counts {@code found} items of its store, and deletes them unless the run is report-only. */
  private RetiredTombstoneHandler wouldDelete(String store, long found) {
    return new RetiredTombstoneHandler() {
      @Override
      public String id() {
        return store;
      }

      @Override
      public void handle(RetiredTombstoneRun run) {
        calls.add(store + ":" + run.getTombstone().key());
        run.report(RetiredRecordKeys.count(store, Outcome.FOUND), String.valueOf(found));
        if (!run.isReportOnly()) {
          deletes.add(store + ":" + run.getTombstone().key());
          run.report(RetiredRecordKeys.count(store, Outcome.DELETED), String.valueOf(found));
        }
      }
    };
  }

  private double items(String tombstone, String store, String outcome) {
    return registry
        .get(RetiredRunTelemetry.ITEMS_METRIC)
        .tags(
            "tombstone",
            tombstone,
            "store",
            store,
            "outcome",
            outcome,
            "mode",
            RetiredRunTelemetry.MODE_REPORT_ONLY)
        .counter()
        .count();
  }

  private List<JsonNode> lines() throws Exception {
    List<JsonNode> lines = new ArrayList<>();
    for (ILoggingEvent event : appender.list) {
      if (event.getLevel() == ch.qos.logback.classic.Level.INFO) {
        lines.add(JSON.readTree(event.getFormattedMessage()));
      }
    }
    return lines;
  }
}
