package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.upgrade.RetiredCleanupHistory;
import com.linkedin.upgrade.RetiredTombstoneCleanupState;
import com.linkedin.upgrade.RetiredTombstoneCleanupStateMap;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import org.slf4j.LoggerFactory;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class PreUpgradeCleanupAnalysisStepTest {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String RUN_ID = "run-1";
  private static final String VERSION = "v1.2.0";
  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);
  private static final RetiredTombstone OLD_ASPECT =
      RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of());

  private final List<String> deletes = new ArrayList<>();
  private final List<String> terminationMessages = new ArrayList<>();
  private RetiredTombstoneKeys forceRescan;
  private RetiredCleanupHistoryStore history;
  private UpgradeContext context;
  private Logger logger;
  private ListAppender<ILoggingEvent> appender;

  @BeforeMethod
  public void setup() {
    deletes.clear();
    terminationMessages.clear();
    forceRescan = RetiredTombstoneKeys.none("forceRescan");
    // The deployment runs the release before VERSION, which had both tombstones: the upgrade to
    // VERSION deletes them.
    InMemoryRetiredCleanupHistoryStore store = new InMemoryRetiredCleanupHistoryStore();
    store.record("v1.1.0", List.of(CONSTRAINT, OLD_ASPECT));
    history = store;
    context = mock(UpgradeContext.class);
    when(context.opContext())
        .thenReturn(TestOperationContexts.systemContextNoSearchAuthorization());
    logger = (Logger) LoggerFactory.getLogger(PreUpgradeCleanupAnalysisStep.class);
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
  public void testSortsWhatItFindsIntoSafeToDeleteAndNeedsAdmin() throws Exception {
    UpgradeStepResult result =
        step(
                List.of(CONSTRAINT),
                lookups(
                    lookup("policies", Level.STOP, 2),
                    lookup("supportOnly", Level.SUPPORT, 1),
                    lookup("incidents", Level.DELETE, 1),
                    lookup("browsePaths", Level.WARN, 3)),
                List.of(wouldDelete("rows", 40)))
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertTrue(deletes.isEmpty());
    JsonNode tombstone = line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0);
    assertEquals(tombstone.get("tombstone").asText(), "constraint");
    assertEquals(tombstone.get("verdict").asText(), "NEEDS_ADMIN");
    assertEquals(tombstone.at("/safeToDelete/ownData/rows/found").asLong(), 40);
    assertEquals(tombstone.at("/safeToDelete/dependentRecords/incidents/found").asLong(), 1);
    assertEquals(tombstone.at("/safeToDelete/editedReferences/browsePaths/found").asLong(), 3);
    JsonNode policies = tombstone.at("/needsAdmin/policies");
    assertEquals(policies.get("found").asLong(), 2);
    assertEquals(policies.at("/records/0/urn").asText(), "urn:li:dataHubView:policies0");
    assertEquals(policies.at("/records/0/field").asText(), "policies.field");
    JsonNode supportOnly = tombstone.at("/needsSupport/supportOnly");
    assertEquals(supportOnly.get("found").asLong(), 1);
    assertEquals(supportOnly.at("/records/0/urn").asText(), "urn:li:dataHubView:supportOnly0");
    assertTrue(tombstone.at("/safeToDelete/editedReferences/supportOnly").isMissingNode());

    JsonNode run = line(PreUpgradeCleanupAnalysisReport.RUN_EVENT, 0);
    assertEquals(run.get("verdict").asText(), "NEEDS_ADMIN");
    assertEquals(run.get("safeToDeleteItems").asLong(), 44);
    assertEquals(run.get("needsAdminItems").asLong(), 2);
    assertEquals(run.get("needsSupportItems").asLong(), 1);
    assertFalse(run.get("incomplete").asBoolean());
    assertEquals(terminationMessages.size(), 1);
    assertEquals(JSON.readTree(terminationMessages.get(0)), run);
  }

  @Test
  public void testATombstoneWithNothingForAnAdminIsSafeToDelete() throws Exception {
    UpgradeStepResult result =
        step(
                List.of(CONSTRAINT, OLD_ASPECT),
                lookups(
                    lookup("incidents", Level.DELETE, 1), lookup("supportOnly", Level.SUPPORT, 1)),
                List.of(wouldDelete("rows", 2)))
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 1).get("verdict").asText(),
        "SAFE_TO_DELETE");
    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.RUN_EVENT, 0).get("verdict").asText(),
        "SAFE_TO_DELETE");
  }

  @Test
  public void testNamesTheSourceThatAddsEachTombstone() throws Exception {
    RetiredTombstone pluginAspect = OLD_ASPECT.withOrigins(List.of("mycompany-dq-model 0.0.3"));

    step(List.of(CONSTRAINT.withOrigins(List.of("core")), pluginAspect), List.of(), List.of())
        .executable()
        .apply(context);

    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0).at("/origins/0").asText(), "core");
    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 1).at("/origins/0").asText(),
        "mycompany-dq-model 0.0.3");
  }

  @Test
  public void testSucceedsWhenAnAdminHasSomethingToRemove() {
    assertEquals(
        step(List.of(CONSTRAINT), lookups(lookup("policies", Level.STOP, 1)), List.of())
            .executable()
            .apply(context)
            .result(),
        DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testAnIncompleteReportFailsEvenWhenAnAdminHasSomethingToRemove() {
    UpgradeStepResult result =
        step(
                List.of(CONSTRAINT),
                lookups(lookup("policies", Level.STOP, 1)),
                List.of(failingHandler()))
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testAnIncompleteReportFailsAndSaysSo() throws Exception {
    UpgradeStepResult result =
        step(List.of(CONSTRAINT), List.of(), List.of(failingHandler())).executable().apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0).get("failedHandler").asText(),
        "rows");
    assertTrue(line(PreUpgradeCleanupAnalysisReport.RUN_EVENT, 0).get("incomplete").asBoolean());
    assertTrue(JSON.readTree(terminationMessages.get(0)).get("incomplete").asBoolean());
    // What the run counted may be short, so nothing is called safe to delete.
    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0).get("verdict").asText(),
        PreUpgradeCleanupAnalysisReport.INCOMPLETE);
    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.RUN_EVENT, 0).get("verdict").asText(),
        PreUpgradeCleanupAnalysisReport.INCOMPLETE);
  }

  @Test
  public void testATombstoneTheUpgradeDoesNotDeleteYetIsWaiting() throws Exception {
    // The release the deployment runs didn't have the tombstone yet.
    InMemoryRetiredCleanupHistoryStore store = new InMemoryRetiredCleanupHistoryStore();
    store.record("v1.1.0", List.of());
    history = store;

    UpgradeStepResult result =
        step(List.of(CONSTRAINT), lookups(lookup("incidents", Level.DELETE, 1)), List.of())
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    JsonNode tombstone = line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0);
    assertEquals(tombstone.get("verdict").asText(), PreUpgradeCleanupAnalysisReport.WAITING);
    assertTrue(tombstone.hasNonNull("waitReason"));
    assertTrue(tombstone.hasNonNull("deleteAfterRelease"));
    JsonNode run = line(PreUpgradeCleanupAnalysisReport.RUN_EVENT, 0);
    assertEquals(run.get("tombstonesWaiting").asInt(), 1);
    assertEquals(run.get("verdict").asText(), PreUpgradeCleanupAnalysisReport.SAFE_TO_DELETE);
  }

  @Test
  public void testTheImmediateDeleteOverrideSkipsTheWait() throws Exception {
    InMemoryRetiredCleanupHistoryStore store = new InMemoryRetiredCleanupHistoryStore();
    store.record("v1.1.0", List.of());
    history = store;

    new PreUpgradeCleanupAnalysisStep(
            opContext -> List.of(CONSTRAINT),
            history,
            VERSION,
            RetiredTombstoneKeys.parse("immediate", CONSTRAINT.key(), false),
            forceRescan,
            List.of(),
            List.of(),
            (opContext, tombstone) -> Map.of(),
            () -> RUN_ID,
            terminationMessages::add)
        .executable()
        .apply(context);

    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0).get("verdict").asText(),
        PreUpgradeCleanupAnalysisReport.SAFE_TO_DELETE);
  }

  @Test
  public void testASettledTombstoneIsListedButNotScanned() throws Exception {
    InMemoryRetiredCleanupHistoryStore store = new InMemoryRetiredCleanupHistoryStore();
    store.record("v1.1.0", List.of(CONSTRAINT));
    store.update(
        context.opContext(),
        h ->
            h.setTombstones(
                new RetiredTombstoneCleanupStateMap(
                    Map.of(
                        CONSTRAINT.key(),
                        new RetiredTombstoneCleanupState().setSettledInRelease("1.1.0")))));
    history = store;

    UpgradeStepResult result =
        step(List.of(CONSTRAINT), lookups(lookup("policies", Level.STOP, 1)), List.of())
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    JsonNode tombstone = line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0);
    assertEquals(tombstone.get("verdict").asText(), PreUpgradeCleanupAnalysisReport.SETTLED);
    assertEquals(tombstone.get("settledInRelease").asText(), "1.1.0");
    JsonNode run = line(PreUpgradeCleanupAnalysisReport.RUN_EVENT, 0);
    assertEquals(run.get("tombstonesSettled").asInt(), 1);
    assertEquals(run.get("needsAdminItems").asLong(), 0);
    assertEquals(run.get("verdict").asText(), PreUpgradeCleanupAnalysisReport.SAFE_TO_DELETE);
  }

  @Test
  public void testAForcedRescanScansASettledTombstone() throws Exception {
    InMemoryRetiredCleanupHistoryStore store = new InMemoryRetiredCleanupHistoryStore();
    store.record("v1.1.0", List.of(CONSTRAINT));
    store.update(
        context.opContext(),
        h ->
            h.setTombstones(
                new RetiredTombstoneCleanupStateMap(
                    Map.of(
                        CONSTRAINT.key(),
                        new RetiredTombstoneCleanupState().setSettledInRelease("1.1.0")))));
    history = store;
    forceRescan = RetiredTombstoneKeys.parse("forceRescan", CONSTRAINT.key(), true);

    step(List.of(CONSTRAINT), lookups(lookup("policies", Level.STOP, 1)), List.of())
        .executable()
        .apply(context);

    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0).get("verdict").asText(),
        PreUpgradeCleanupAnalysisReport.NEEDS_ADMIN);
  }

  @Test
  public void testALookupThatCouldNotLookMakesTheReportIncomplete() throws Exception {
    UpgradeStepResult result =
        step(List.of(CONSTRAINT), lookups(notLooking("incomingEdges")), List.of())
            .executable()
            .apply(context);

    // A deleting run skips the tombstone, and references it couldn't see may be there.
    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    JsonNode tombstone = line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0);
    assertEquals(tombstone.get("verdict").asText(), PreUpgradeCleanupAnalysisReport.INCOMPLETE);
    assertTrue(tombstone.get("reason").asText().contains("incomingEdges"));
    assertTrue(tombstone.get("notLookedUp").has("incomingEdges"));
  }

  @Test
  public void testAStoreWithALevelThisReleaseDoesNotKnowIsNotCalledSafe() throws Exception {
    RetiredTombstoneHandler future =
        new RetiredTombstoneHandler() {
          @Override
          public String id() {
            return "future";
          }

          @Override
          public void handle(RetiredTombstoneRun run) {
            run.report(RetiredRecordKeys.count("future", Outcome.FOUND), "3");
            run.report(RetiredRecordKeys.detail("future", RetiredRecordKeys.LEVEL), "NEWER");
          }
        };

    UpgradeStepResult result =
        step(List.of(CONSTRAINT), List.of(), List.of(future)).executable().apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    JsonNode tombstone = line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0);
    assertEquals(tombstone.get("verdict").asText(), PreUpgradeCleanupAnalysisReport.INCOMPLETE);
    assertEquals(tombstone.get("notLookedUp").get("future").get("unknownLevel").asText(), "NEWER");
    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.RUN_EVENT, 0).get("safeToDeleteItems").asLong(), 0);
  }

  @Test
  public void testAnUnreadableHistoryMakesTheReportIncomplete() throws Exception {
    history =
        new RetiredCleanupHistoryStore() {
          @Override
          public RetiredCleanupHistory read(OperationContext opContext) {
            throw new IllegalStateException("database down");
          }

          @Override
          public RetiredCleanupHistory update(
              OperationContext opContext, UnaryOperator<RetiredCleanupHistory> change) {
            throw new AssertionError("The analysis writes nothing");
          }
        };

    UpgradeStepResult result =
        step(List.of(CONSTRAINT), List.of(), List.of()).executable().apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    JsonNode tombstone = line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0);
    assertEquals(tombstone.get("verdict").asText(), PreUpgradeCleanupAnalysisReport.INCOMPLETE);
    assertEquals(
        tombstone.get("waitReason").asText(), DeleteRetiredEntitiesStep.HISTORY_UNREADABLE_REASON);
    assertTrue(line(PreUpgradeCleanupAnalysisReport.RUN_EVENT, 0).get("incomplete").asBoolean());
  }

  @Test
  public void testReportsTheReferrersTheLastDeletingRunLeftPending() throws Exception {
    Map<String, String> lastRecord =
        Map.of(
            RetiredRecordKeys.pending("rows", 0), "urn:li:corpuser:a ownership",
            RetiredRecordKeys.pending("rows", 1), "urn:li:corpuser:b ownership");

    UpgradeStepResult result =
        step(
                List.of(CONSTRAINT),
                List.of(),
                List.of(countsPreviousPending("rows")),
                (opContext, tombstone) ->
                    tombstone.equals(CONSTRAINT) ? lastRecord : Map.<String, String>of())
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0)
            .at("/safeToDelete/ownData/rows/found")
            .asLong(),
        2);
  }

  @Test
  public void testAnUnreadableRecordMakesTheReportIncomplete() throws Exception {
    UpgradeStepResult result =
        step(
                List.of(CONSTRAINT, OLD_ASPECT),
                List.of(),
                List.of(wouldDelete("rows", 2)),
                (opContext, tombstone) -> {
                  if (tombstone.equals(CONSTRAINT)) {
                    throw new IllegalStateException("database down");
                  }
                  return Map.of();
                })
            .executable()
            .apply(context);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    JsonNode unreadable = line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 0);
    assertEquals(
        unreadable.get("analysisStatus").asText(), DeleteRetiredEntitiesStep.STATUS_FAILED);
    assertTrue(
        unreadable
            .get(DeleteRetiredEntitiesStep.ERROR_KEY)
            .asText()
            .startsWith(PreUpgradeCleanupAnalysisStep.UNREADABLE_RECORD_ERROR));
    // The other tombstone is still analysed.
    assertEquals(
        line(PreUpgradeCleanupAnalysisReport.TOMBSTONE_EVENT, 1)
            .at("/safeToDelete/ownData/rows/found")
            .asLong(),
        2);
    assertTrue(line(PreUpgradeCleanupAnalysisReport.RUN_EVENT, 0).get("incomplete").asBoolean());
  }

  /** Counts the referrers of {@code store} the last deleting run left pending. */
  private static RetiredTombstoneHandler countsPreviousPending(String store) {
    return new RetiredTombstoneHandler() {
      @Override
      public String id() {
        return store;
      }

      @Override
      public void handle(RetiredTombstoneRun run) {
        run.report(
            RetiredRecordKeys.count(store, Outcome.FOUND),
            String.valueOf(run.previousPending(store).size()));
      }
    };
  }

  private static RetiredTombstoneHandler failingHandler() {
    return new RetiredTombstoneHandler() {
      @Override
      public String id() {
        return "rows";
      }

      @Override
      public void handle(RetiredTombstoneRun run) {
        throw new IllegalStateException("database down");
      }
    };
  }

  private PreUpgradeCleanupAnalysisStep step(
      List<RetiredTombstone> tombstones,
      List<RetiredTombstoneCheck> checks,
      List<RetiredTombstoneHandler> handlers) {
    return step(tombstones, checks, handlers, (opContext, tombstone) -> Map.of());
  }

  private PreUpgradeCleanupAnalysisStep step(
      List<RetiredTombstone> tombstones,
      List<RetiredTombstoneCheck> checks,
      List<RetiredTombstoneHandler> handlers,
      BiFunction<OperationContext, RetiredTombstone, Map<String, String>> previousRecords) {
    return new PreUpgradeCleanupAnalysisStep(
        opContext -> tombstones,
        history,
        VERSION,
        RetiredTombstoneKeys.none("immediate"),
        forceRescan,
        checks,
        handlers,
        previousRecords,
        () -> RUN_ID,
        terminationMessages::add);
  }

  private static List<RetiredTombstoneCheck> lookups(RetiredReferenceLookup... lookups) {
    return List.of(
        new RetiredReferenceLookupsCheck(
            "referenceLookups",
            List.of(lookups),
            // A place removes every Warn store, as in the cleanup.
            Arrays.stream(lookups)
                .filter(lookup -> lookup.level() == Level.WARN)
                .map(RetiredReferenceLookup::id)
                .collect(Collectors.toSet())));
  }

  private JsonNode line(String event, int index) throws Exception {
    List<JsonNode> lines = new ArrayList<>();
    for (ILoggingEvent logged : appender.list) {
      String message = logged.getFormattedMessage();
      if (message.startsWith("{")) {
        JsonNode node = JSON.readTree(message);
        if (event.equals(node.get("event").asText())) {
          lines.add(node);
        }
      }
    }
    return lines.get(index);
  }

  private static RetiredReferenceLookup lookup(String id, Level level, int references) {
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
        RetiredReferenceFindings.Collector collector = RetiredReferenceFindings.collector();
        for (int i = 0; i < references; i++) {
          collector.found("urn:li:dataHubView:" + id + i, id + ".field");
        }
        return collector.build();
      }
    };
  }

  private static RetiredReferenceLookup notLooking(String id) {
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
        return Level.STOP;
      }

      @Override
      public boolean looksUpAspects() {
        return false;
      }

      @Override
      public RetiredReferenceFindings find(RetiredTombstoneRun run) {
        return RetiredReferenceFindings.notLooked("the graph store isn't supported");
      }
    };
  }

  /** Counts {@code found} items of its store, and would delete them in a run that deletes. */
  private RetiredTombstoneHandler wouldDelete(String store, long found) {
    return new RetiredTombstoneHandler() {
      @Override
      public String id() {
        return store;
      }

      @Override
      public void handle(RetiredTombstoneRun run) {
        run.report(RetiredRecordKeys.count(store, Outcome.FOUND), String.valueOf(found));
        if (!run.isReportOnly()) {
          deletes.add(store + ":" + run.getTombstone().key());
        }
      }
    };
  }
}
