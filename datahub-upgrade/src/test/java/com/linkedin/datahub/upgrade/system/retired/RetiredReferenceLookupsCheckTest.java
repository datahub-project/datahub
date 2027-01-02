package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.utils.retired.ReferenceFix;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredReferenceLookupsCheckTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone OLD_THING =
      RetiredTombstone.ofEntityType("oldThing", false);

  private static final Pattern COUNT_KEY =
      Pattern.compile("count\\.[a-z][A-Za-z0-9]*\\.(found|deleted|skipped|failed)");
  private static final Pattern DETAIL_KEY = Pattern.compile("[a-z][A-Za-z0-9]*\\..+");
  private static final Pattern SAMPLE_KEY =
      Pattern.compile("[a-z][A-Za-z0-9]*\\.sample\\.(\\d+)(\\.field)?");

  private final List<String> calls = new ArrayList<>();

  @BeforeMethod
  public void setup() {
    calls.clear();
  }

  @Test
  public void testRecordKeysFollowTheConvention() {
    RetiredReferenceFindings.Collector views = RetiredReferenceFindings.collector();
    views.found("urn:li:dataHubView:a", "dataHubViewInfo.definition.filter");
    views.found("urn:li:dataHubView:b", null);
    views.skipped();
    RetiredTombstoneRun run = run(OLD_THING, false);

    check(
            lookup("views", Level.STOP, r -> views.build()),
            lookup("incomingEdges", Level.WARN, r -> RetiredReferenceFindings.collector().build()))
        .skipReason(run);

    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.views.found"), "2");
    assertEquals(report.get("count.views.skipped"), "1");
    assertEquals(report.get("count.views.failed"), "0");
    assertEquals(report.get("views.level"), "STOP");
    assertEquals(report.get("views.sample.0"), "urn:li:dataHubView:a");
    assertEquals(report.get("views.sample.0.field"), "dataHubViewInfo.definition.filter");
    assertEquals(report.get("views.sample.1"), "urn:li:dataHubView:b");
    assertFalse(report.containsKey("views.sample.1.field"));
    assertEquals(report.get("count.incomingEdges.found"), "0");
    assertEquals(report.get("incomingEdges.level"), "WARN");
    assertFollowsTheConvention(report);
  }

  @Test
  public void testStopLookupRecordsTheUiPageWhereAnAdminDeletesIt() {
    RetiredTombstoneRun run = run(OLD_THING, true);

    check(
            new UiLookup("policies", ReferenceFix.POLICIES),
            lookup("catalogFields", Level.STOP, r -> found(1)))
        .skipReason(run);

    Map<String, String> report = run.getReport();
    assertEquals(report.get("policies.fix"), "Settings > Permissions > Policies");
    assertFalse(report.containsKey("catalogFields.fix"));
    assertFollowsTheConvention(report);
  }

  @Test
  public void testOnlyStopReferencesSkipADeletingRun() {
    RetiredTombstoneRun run = run(OLD_THING, false);

    assertEquals(
        check(lookup("supportOnly", Level.SUPPORT, r -> found(1))).skipReason(run),
        Optional.empty());
    assertEquals(run.getReport().get("count.supportOnly.found"), "1");
    assertEquals(
        check(
                lookup("supportOnly", Level.SUPPORT, r -> found(1)),
                lookup("policies", Level.STOP, r -> found(1)))
            .skipReason(run(OLD_THING, false)),
        Optional.of("references found: policies=1"));
  }

  @Test
  public void testKeepsAtMostTwentySamplesPerStore() {
    RetiredReferenceFindings.Collector many = RetiredReferenceFindings.collector();
    for (int i = 0; i < 150; i++) {
      many.found("urn:li:dataHubPolicy:" + i, null);
    }
    RetiredTombstoneRun run = run(OLD_THING, false);

    check(lookup("policies", Level.STOP, r -> many.build())).skipReason(run);

    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.policies.found"), "150");
    assertEquals(report.get("policies.sample.19"), "urn:li:dataHubPolicy:19");
    assertFalse(report.containsKey("policies.sample.20"));
    assertEquals(sampleCount(report, "policies"), 20);
    // A lookup that builds its own findings is cut as well.
    List<RetiredReferenceFindings.Sample> samples = new ArrayList<>();
    for (int i = 0; i < 150; i++) {
      samples.add(new RetiredReferenceFindings.Sample("urn:li:dataset:" + i, null));
    }
    assertEquals(new RetiredReferenceFindings(150, 0, 0, samples, null, null).samples().size(), 20);
  }

  @Test
  public void testKeepsSamplesOfStopAndSupportStoresOnly() {
    RetiredTombstoneRun run = run(OLD_THING, true);

    checkRemoving(
            Set.of("incomingEdges"),
            lookup("incidents", Level.DELETE, r -> withKept(found(3), found(2))),
            lookup("incomingEdges", Level.WARN, r -> found(3)),
            lookup("policies", Level.STOP, r -> found(3)),
            lookup("supportOnly", Level.SUPPORT, r -> found(2)))
        .skipReason(run);

    Map<String, String> report = run.getReport();
    assertEquals(sampleCount(report, "policies"), 3);
    assertEquals(sampleCount(report, "supportOnly"), 2);
    assertEquals(report.get("supportOnly.level"), "SUPPORT");
    assertEquals(sampleCount(report, "incidentsKept"), 2);
    // Delete and Warn stores keep their counts without samples.
    assertEquals(sampleCount(report, "incidents"), 0);
    assertEquals(report.get("count.incidents.found"), "3");
    assertEquals(sampleCount(report, "incomingEdges"), 0);
    assertEquals(report.get("count.incomingEdges.found"), "3");
    assertFollowsTheConvention(report);
  }

  @Test
  public void testKeepsAtMostFiveHundredSamplesPerRecord() {
    List<RetiredReferenceLookup> lookups = new ArrayList<>();
    for (int i = 0; i < 27; i++) {
      lookups.add(lookup("stopPlace" + i, Level.STOP, r -> found(30)));
    }
    RetiredTombstoneRun run = run(OLD_THING, true);

    check(lookups.toArray(RetiredReferenceLookup[]::new)).skipReason(run);

    Map<String, String> report = run.getReport();
    // 25 stores fill the record with 20 samples each; the rest keep exact counts.
    for (int i = 0; i < 25; i++) {
      assertEquals(sampleCount(report, "stopPlace" + i), 20, "stopPlace" + i);
    }
    for (int i = 25; i < 27; i++) {
      assertEquals(sampleCount(report, "stopPlace" + i), 0, "stopPlace" + i);
      assertEquals(report.get("count.stopPlace" + i + ".found"), "30");
    }
    assertEquals(
        report.keySet().stream().filter(key -> SAMPLE_KEY.matcher(key).matches()).count(), 500);
    assertFollowsTheConvention(report);
  }

  @Test
  public void testCutsLongSampleValues() {
    String longUrn = "urn:li:dataset:" + "x".repeat(2000);
    RetiredReferenceFindings.Collector collector = RetiredReferenceFindings.collector();
    collector.found(longUrn, "y".repeat(2000));
    RetiredTombstoneRun run = run(OLD_THING, false);

    check(lookup("savedViews", Level.STOP, r -> collector.build())).skipReason(run);

    assertEquals(
        run.getReport().get("savedViews.sample.0").length(),
        RetiredRecordKeys.MAX_VALUE_LENGTH + 3);
    assertEquals(
        run.getReport().get("savedViews.sample.0.field").length(),
        RetiredRecordKeys.MAX_VALUE_LENGTH + 3);
  }

  @Test
  public void testAReferenceSkipsTheTombstoneAfterEveryLookupRan() {
    RetiredTombstoneRun run = run(OLD_THING, false);

    Optional<String> reason =
        check(
                lookup("views", Level.STOP, r -> found(2)),
                lookup("forms", Level.STOP, r -> found(0)))
            .skipReason(run);

    assertEquals(calls, List.of("views", "forms"));
    assertEquals(reason, Optional.of("references found: views=2"));
  }

  @Test
  public void testRecordsToDeleteDoNotStopTheTombstone() {
    RetiredTombstoneRun run = run(OLD_THING, false);

    Optional<String> reason =
        check(lookup("incidents", Level.DELETE, r -> withKept(found(2), found(0)))).skipReason(run);

    assertEquals(reason, Optional.empty());
    assertEquals(run.getReport().get("count.incidents.found"), "2");
    assertEquals(run.getReport().get("incidents.level"), "DELETE");
    assertEquals(run.getReport().get("count.incidentsKept.found"), "0");
    assertEquals(run.getReport().get("incidentsKept.level"), "SUPPORT");
    assertFollowsTheConvention(run.getReport());
  }

  @Test
  public void testARecordThatAlsoNamesAnotherEntityIsReportedWithoutStoppingTheTombstone() {
    RetiredReferenceFindings.Collector kept = RetiredReferenceFindings.collector();
    kept.found("urn:li:incident:mixed", "incidentInfo.entities: urn:li:chart:(looker,c)");
    RetiredTombstoneRun run = run(OLD_THING, false);

    Optional<String> reason =
        check(lookup("incidents", Level.DELETE, r -> withKept(found(2), kept.build())))
            .skipReason(run);

    assertEquals(reason, Optional.empty());
    assertEquals(run.getReport().get("count.incidents.found"), "2");
    assertEquals(run.getReport().get("incidentsKept.sample.0"), "urn:li:incident:mixed");
    assertEquals(
        run.getReport().get("incidentsKept.sample.0.field"),
        "incidentInfo.entities: urn:li:chart:(looker,c)");
    assertFollowsTheConvention(run.getReport());
  }

  @Test
  public void testReportOnlyRecordsTheSameFindingsWithoutSkipping() {
    RetiredTombstoneRun real = run(OLD_THING, false);
    RetiredTombstoneRun reportOnly = run(OLD_THING, true);
    RetiredReferenceLookupsCheck check =
        check(
            lookup("views", Level.STOP, r -> found(2)),
            lookup("incomingEdges", Level.WARN, r -> RetiredReferenceFindings.notLooked("neo4j")));

    assertTrue(check.skipReason(real).isPresent());
    assertEquals(check.skipReason(reportOnly), Optional.empty());

    // The report-only run also records that a deleting run skips the tombstone.
    Map<String, String> reported = new HashMap<>(reportOnly.getReport());
    assertEquals(
        reported.remove(DeleteRetiredEntitiesStep.REASON_KEY),
        check.id() + ": couldn't look for references: incomingEdges (neo4j)");
    assertEquals(reported, real.getReport());
  }

  @Test
  public void testALookupThatCannotLookSkipsTheTombstone() {
    RetiredTombstoneRun run = run(OLD_THING, false);

    Optional<String> reason =
        check(
                lookup(
                    "incomingEdges",
                    Level.WARN,
                    r -> RetiredReferenceFindings.notLooked("the graph is on neo4j")))
            .skipReason(run);

    assertEquals(
        reason, Optional.of("couldn't look for references: incomingEdges (the graph is on neo4j)"));
    assertEquals(run.getReport().get("incomingEdges.skipReason"), "the graph is on neo4j");
    assertFalse(run.getReport().containsKey("count.incomingEdges.found"));
  }

  @Test
  public void testAFailedLookupFailsTheTombstoneAfterTheOthersRan() {
    RetiredTombstoneRun run = run(OLD_THING, false);
    RetiredReferenceLookupsCheck check =
        check(
            lookup(
                "incomingEdges",
                Level.WARN,
                r -> {
                  throw new IllegalStateException("search is down");
                }),
            lookup("forms", Level.STOP, r -> found(0)));

    expectThrows(IllegalStateException.class, () -> check.skipReason(run));

    assertEquals(calls, List.of("incomingEdges", "forms"));
    assertEquals(
        run.getReport().get("incomingEdges.error"), "IllegalStateException: search is down");
    assertEquals(run.getReport().get("count.forms.found"), "0");
    assertFollowsTheConvention(run.getReport());
  }

  @Test
  public void testUnreadableRecordsFailTheTombstoneInBothModes() {
    RetiredReferenceFindings.Collector partly = RetiredReferenceFindings.collector();
    partly.failed();
    RetiredReferenceLookupsCheck check = check(lookup("forms", Level.STOP, r -> partly.build()));

    expectThrows(IllegalStateException.class, () -> check.skipReason(run(OLD_THING, false)));
    RetiredTombstoneRun reportOnly = run(OLD_THING, true);
    expectThrows(IllegalStateException.class, () -> check.skipReason(reportOnly));
    assertEquals(reportOnly.getReport().get("count.forms.failed"), "1");
  }

  @Test
  public void testAReferenceFoundOutweighsAFailedLookup() {
    Optional<String> reason =
        check(
                lookup(
                    "incomingEdges",
                    Level.WARN,
                    r -> {
                      throw new IllegalStateException("search is down");
                    }),
                lookup("views", Level.STOP, r -> found(1)))
            .skipReason(run(OLD_THING, false));

    assertEquals(reason, Optional.of("references found: views=1"));
  }

  @Test
  public void testAnAspectTombstoneRunsOnlyTheLookupsThatLookUpAspects() {
    RetiredTombstoneRun run =
        run(RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of()), false);

    Optional<String> reason =
        check(
                lookup("policies", Level.STOP, r -> found(1)),
                aspectLookup("views", Level.STOP, r -> found(1)),
                lookup("incomingEdges", Level.WARN, r -> found(1)))
            .skipReason(run);

    assertEquals(reason, Optional.of("references found: views=1"));
    assertEquals(calls, List.of("views"));
    assertEquals(run.getReport().get("count.views.found"), "1");
    assertEquals(run.getReport().get("views.level"), "STOP");
    assertEquals(
        run.getReport().get("policies.skipReason"),
        RetiredReferenceLookupsCheck.ASPECT_TOMBSTONE_REASON);
    assertEquals(
        run.getReport().get("incomingEdges.skipReason"),
        RetiredReferenceLookupsCheck.ASPECT_TOMBSTONE_REASON);
    assertFalse(run.getReport().containsKey("count.policies.found"));
    assertFollowsTheConvention(run.getReport());
  }

  @Test
  public void testAnAspectTombstoneWithoutLookupsThatLookUpAspectsPasses() {
    RetiredTombstoneRun run =
        run(RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of()), false);

    Optional<String> reason =
        check(lookup("incomingEdges", Level.WARN, r -> found(1))).skipReason(run);

    assertEquals(reason, Optional.empty());
    assertTrue(calls.isEmpty());
  }

  @Test
  public void testRenewsTheLockBetweenLookups() {
    AtomicInteger renewals = new AtomicInteger();
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-1",
            OLD_THING,
            false,
            Map.of(),
            () -> {
              renewals.incrementAndGet();
              return true;
            });

    check(
            lookup("views", Level.STOP, r -> found(0)),
            lookup("forms", Level.STOP, r -> found(0)),
            lookup("tests", Level.STOP, r -> found(0)))
        .skipReason(run);

    assertEquals(renewals.get(), 2);
  }

  @Test
  public void testLookupIdsMustBeDistinctStores() {
    expectThrows(
        IllegalArgumentException.class,
        () -> check(lookup("graph.edges", Level.WARN, r -> found(0))));
    expectThrows(
        IllegalArgumentException.class,
        () -> check(lookup("IncomingEdges", Level.WARN, r -> found(0))));
    expectThrows(
        IllegalArgumentException.class, () -> check(lookup("rows", Level.DELETE, r -> found(0))));
    // Every store a handler or the edge lookup writes is taken, and count is not a store.
    for (String taken : List.of("graphNodes", "graphVia", "outgoingEdges", "count")) {
      expectThrows(
          IllegalArgumentException.class, () -> check(lookup(taken, Level.WARN, r -> found(0))));
    }
    expectThrows(
        IllegalArgumentException.class,
        () ->
            check(
                lookup("views", Level.STOP, r -> found(0)),
                lookup("views", Level.STOP, r -> found(0))));
    // A Delete or Warn lookup also writes its kept store.
    expectThrows(
        IllegalArgumentException.class,
        () ->
            check(
                lookup("incidents", Level.DELETE, r -> found(0)),
                lookup("incidentsKept", Level.STOP, r -> found(0))));
    expectThrows(
        IllegalArgumentException.class,
        () ->
            check(
                lookup("relationships", Level.WARN, r -> found(0)),
                lookup("relationshipsKept", Level.STOP, r -> found(0))));
  }

  @Test
  public void testAReferrerAPlaceLeavesIsReportedWithoutStoppingTheTombstone() {
    RetiredTombstoneRun run = run(OLD_THING, false);

    Optional<String> reason =
        checkRemoving(
                Set.of("relationships"),
                lookup("relationships", Level.WARN, r -> withKept(found(3), found(1))))
            .skipReason(run);

    assertEquals(reason, Optional.empty());
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.relationships.found"), "3");
    assertEquals(report.get("count.relationshipsKept.found"), "1");
    assertEquals(report.get("relationshipsKept.level"), "SUPPORT");
    assertFollowsTheConvention(report);
  }

  @Test
  public void testWarnReferencesAPlaceRemovesDoNotStopTheTombstone() {
    RetiredTombstoneRun run = run(OLD_THING, false);

    Optional<String> reason =
        checkRemoving(
                Set.of("relationships"),
                lookup("relationships", Level.WARN, r -> found(3)),
                lookup("urnFields", Level.WARN, r -> found(0)))
            .skipReason(run);

    assertEquals(reason, Optional.empty());
    assertEquals(run.getReport().get("count.relationships.found"), "3");
    assertEquals(run.getReport().get("relationships.level"), "WARN");
  }

  /**
   * They are recorded as Support references, with samples, so the record says what the cleanup
   * left; they don't stop the tombstone.
   */
  @Test
  public void testWarnReferencesNoPlaceRemovesAreReportedWithoutStoppingTheTombstone() {
    RetiredTombstoneRun run = run(OLD_THING, false);

    Optional<String> reason =
        checkRemoving(
                Set.of("relationships"),
                lookup("relationships", Level.WARN, r -> found(3)),
                lookup("urnFields", Level.WARN, r -> found(2)),
                lookup("emptyWarn", Level.WARN, r -> found(0)),
                lookup("incomingEdges", Level.SUPPORT, r -> found(1)))
            .skipReason(run);

    assertEquals(reason, Optional.empty());
    Map<String, String> report = run.getReport();
    assertEquals(report.get("incomingEdges.level"), "SUPPORT");
    assertEquals(report.get("urnFields.level"), "SUPPORT");
    assertEquals(sampleCount(report, "urnFields"), 2);
    assertEquals(report.get("relationships.level"), "WARN");
    assertEquals(sampleCount(report, "relationships"), 0);
    assertEquals(report.get("emptyWarn.level"), "WARN");
  }

  /** The catalog field lookup runs after every other lookup, wherever it is in the list. */
  @Test
  public void testRunsTheCatalogFieldLookupLast() {
    CatalogFieldReferenceLookup catalog =
        new CatalogFieldReferenceLookup(
            ReferenceCatalog.load(OP_CONTEXT.getEntityRegistry()),
            new StoredRows().aspectDao,
            List::of) {
          @Override
          public RetiredReferenceFindings find(RetiredTombstoneRun run) {
            calls.add(id());
            return found(0);
          }
        };

    check(
            catalog,
            lookup("policies", Level.STOP, r -> found(0)),
            lookup("views", Level.STOP, r -> found(0)))
        .skipReason(run(OLD_THING, false));

    assertEquals(calls, List.of("policies", "views", CatalogFieldReferenceLookup.ID));
  }

  @Test
  public void testOnlyAWarnLookupCanBeRemoved() {
    expectThrows(
        IllegalArgumentException.class,
        () -> checkRemoving(Set.of("views"), lookup("views", Level.STOP, r -> found(0))));
    expectThrows(
        IllegalArgumentException.class,
        () -> checkRemoving(Set.of("relationships"), lookup("views", Level.STOP, r -> found(0))));
  }

  /** Every key is a count with a non-negative integer, or a detail of a store. */
  static void assertFollowsTheConvention(Map<String, String> report) {
    for (Map.Entry<String, String> entry : report.entrySet()) {
      String key = entry.getKey();
      if (key.startsWith("count.")) {
        assertTrue(COUNT_KEY.matcher(key).matches(), key);
        assertTrue(entry.getValue().matches("\\d+"), key + "=" + entry.getValue());
        continue;
      }
      assertTrue(DETAIL_KEY.matcher(key).matches(), key);
      if (key.endsWith(".level")) {
        assertTrue(List.of("STOP", "SUPPORT", "DELETE", "WARN").contains(entry.getValue()), key);
      }
      if (RetiredRecordKeys.parsePending(key) != null) {
        assertTrue(
            RetiredReferencePlace.AspectRef.parse(entry.getValue()) != null,
            key + "=" + entry.getValue());
      }
      java.util.regex.Matcher sample = SAMPLE_KEY.matcher(key);
      if (sample.matches()) {
        assertTrue(Integer.parseInt(sample.group(1)) < RetiredRecordKeys.MAX_SAMPLES, key);
        if (sample.group(2) == null) {
          assertTrue(entry.getValue().startsWith("urn:li:"), key + "=" + entry.getValue());
        }
      }
    }
  }

  private static long sampleCount(Map<String, String> report, String store) {
    return report.keySet().stream()
        .filter(key -> key.matches(Pattern.quote(store) + "\\.sample\\.\\d+"))
        .count();
  }

  private static RetiredReferenceFindings found(int count) {
    RetiredReferenceFindings.Collector collector = RetiredReferenceFindings.collector();
    for (int i = 0; i < count; i++) {
      collector.found("urn:li:dataHubView:" + i, null);
    }
    return collector.build();
  }

  private static RetiredReferenceFindings withKept(
      RetiredReferenceFindings toDelete, RetiredReferenceFindings kept) {
    return new RetiredReferenceFindings(
        toDelete.found(), toDelete.skipped(), toDelete.failed(), toDelete.samples(), null, kept);
  }

  private static RetiredTombstoneRun run(RetiredTombstone tombstone, boolean reportOnly) {
    return new RetiredTombstoneRun(
        OP_CONTEXT, "run-1", tombstone, reportOnly, Map.of(), () -> true);
  }

  private static RetiredReferenceLookupsCheck check(RetiredReferenceLookup... lookups) {
    return checkRemoving(Set.of(), lookups);
  }

  private static RetiredReferenceLookupsCheck checkRemoving(
      Set<String> removedLookups, RetiredReferenceLookup... lookups) {
    return new RetiredReferenceLookupsCheck("referenceLookups", List.of(lookups), removedLookups);
  }

  private static final class UiLookup implements RetiredReferenceLookup, AdminDeletesInUi {
    private final String id;
    private final ReferenceFix fix;

    UiLookup(String id, ReferenceFix fix) {
      this.id = id;
      this.fix = fix;
    }

    @Override
    public String id() {
      return id;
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
    public RetiredReferenceFindings find(RetiredTombstoneRun run) {
      return found(1);
    }

    @Override
    public boolean looksUpAspects() {
      return false;
    }

    @Override
    public List<CoveredField> coveredFields() {
      return List.of();
    }

    @Override
    public ReferenceFix fix() {
      return fix;
    }
  }

  /** A lookup of a place that only names entities, such as graph edges. */
  private RetiredReferenceLookup lookup(
      String id, Level level, Function<RetiredTombstoneRun, RetiredReferenceFindings> body) {
    return new FakeLookup(id, level, false, body);
  }

  /** A lookup of a place that can also name an aspect's search fields, such as saved views. */
  private RetiredReferenceLookup aspectLookup(
      String id, Level level, Function<RetiredTombstoneRun, RetiredReferenceFindings> body) {
    return new FakeLookup(id, level, true, body);
  }

  private final class FakeLookup implements RetiredReferenceLookup {
    private final String id;
    private final Level level;
    private final boolean looksUpAspects;
    private final Function<RetiredTombstoneRun, RetiredReferenceFindings> body;

    private FakeLookup(
        String id,
        Level level,
        boolean looksUpAspects,
        Function<RetiredTombstoneRun, RetiredReferenceFindings> body) {
      this.id = id;
      this.level = level;
      this.looksUpAspects = looksUpAspects;
      this.body = body;
    }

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
      return looksUpAspects;
    }

    @Override
    public RetiredReferenceFindings find(RetiredTombstoneRun run) {
      calls.add(id);
      return body.apply(run);
    }
  }
}
