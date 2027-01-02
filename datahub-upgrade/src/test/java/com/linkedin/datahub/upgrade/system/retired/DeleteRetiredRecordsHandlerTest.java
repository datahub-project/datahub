package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionType;
import com.linkedin.assertion.CustomAssertionInfo;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.GraphIndexSearch;
import com.linkedin.incident.IncidentInfo;
import com.linkedin.incident.IncidentState;
import com.linkedin.incident.IncidentStatus;
import com.linkedin.incident.IncidentType;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.search.SearchService;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.search.DocValueFormat;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Each Delete-level lookup finds the records about the retired type, and the handler deletes them.
 * Search and storage are faked: the search returns the candidates, and the stored rows decide.
 */
public class DeleteRetiredRecordsHandlerTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final String TYPE = "oldThing";
  private static final String OLD_A = "urn:li:oldThing:a";
  private static final String OLD_COLUMN = "urn:li:schemaField:(urn:li:oldThing:a,col_a)";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,db.table_a,PROD)";
  private static final String ACTOR = "urn:li:corpuser:admin";
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private SearchService searchService;
  private AspectDao aspectDao;
  private final Map<String, List<List<String>>> pagesByEntity = new HashMap<>();
  private final Map<String, Filter> filtersByEntity = new HashMap<>();
  private final Map<String, EntityAspect> rows = new HashMap<>();
  // Writers delete from several threads.
  private final List<Urn> deleted = Collections.synchronizedList(new ArrayList<>());
  private final Set<Urn> failing = new HashSet<>();
  private int writers;
  private final List<List<String>> edgePages = new ArrayList<>();
  private final List<SearchSourceBuilder> graphQueries = new ArrayList<>();

  @BeforeMethod
  public void setup() {
    searchService = mock(SearchService.class);
    aspectDao = mock(AspectDao.class);
    pagesByEntity.clear();
    filtersByEntity.clear();
    rows.clear();
    deleted.clear();
    failing.clear();
    writers = 1;
    edgePages.clear();
    graphQueries.clear();
    when(searchService.scrollAcrossEntities(
            any(OperationContext.class),
            anyList(),
            eq("*"),
            any(Filter.class),
            isNull(),
            any(),
            isNull(),
            anyInt()))
        .thenAnswer(
            invocation -> {
              List<String> entities = invocation.getArgument(1);
              String entity = entities.get(0);
              filtersByEntity.put(entity, invocation.getArgument(3));
              String scrollId = invocation.getArgument(5);
              int page = scrollId == null ? 0 : Integer.parseInt(scrollId);
              List<List<String>> pages = pagesByEntity.getOrDefault(entity, List.of());
              List<String> urns = page < pages.size() ? pages.get(page) : List.of();
              ScrollResult result =
                  new ScrollResult()
                      .setEntities(
                          new SearchEntityArray(
                              urns.stream()
                                  .map(urn -> new SearchEntity().setEntity(UrnUtils.getUrn(urn)))
                                  .toList()))
                      .setNumEntities(urns.size())
                      .setPageSize(urns.size())
                      .setMetadata(new SearchResultMetadata());
              if (page + 1 < pages.size()) {
                result.setScrollId(String.valueOf(page + 1));
              }
              return result;
            });
    when(aspectDao.batchGet(any(OperationContext.class), any(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              Set<EntityAspectIdentifier> keys = invocation.getArgument(1);
              Map<EntityAspectIdentifier, EntityAspect> found = new HashMap<>();
              for (EntityAspectIdentifier key : keys) {
                EntityAspect row = rows.get(key.getUrn() + " " + key.getAspect());
                if (row != null) {
                  found.put(key, row);
                }
              }
              return found;
            });
  }

  @Test
  public void testIncidentsOnlyOnTheTypeAreFoundAndDeleted() {
    found("incident", "urn:li:incident:only", "urn:li:incident:column");
    stored("urn:li:incident:only", "incidentInfo", incident(OLD_A));
    stored("urn:li:incident:column", "incidentInfo", incident(OLD_COLUMN));
    RetiredRecordLookup lookup =
        new IncidentRecordLookup(searchService, null, aspectDao, this::delete);

    assertFoundAndDeleted(lookup, "urn:li:incident:only", "urn:li:incident:column");
    assertFilter("incident", "entities", Condition.START_WITH);
    assertEquals(
        RetiredRecordLookup.decide(
                UrnUtils.getUrn("urn:li:incident:only"),
                lookup.subjects(
                    OP_CONTEXT, UrnUtils.getUrn("urn:li:incident:only"), incident(OLD_A), TYPE))
            .field(),
        "incidentInfo.entities");
  }

  @Test
  public void testAssertionsOnTheTypeAreFoundAndDeleted() {
    found("assertion", "urn:li:assertion:a1");
    stored("urn:li:assertion:a1", "assertionInfo", assertion(OLD_A, OLD_A));

    assertFoundAndDeleted(
        new AssertionRecordLookup(searchService, null, aspectDao, this::delete),
        "urn:li:assertion:a1");
    assertFilter("assertion", "entity", Condition.START_WITH);
  }

  @Test
  public void testSchemaFieldsOfTheTypeAreFoundAndDeleted() {
    found("schemaField", OLD_COLUMN);

    assertFoundAndDeleted(new SchemaFieldRecordLookup(searchService, this::delete), OLD_COLUMN);
    Criterion criterion = assertFilter("schemaField", "urn", Condition.START_WITH);
    assertEquals(criterion.getValues(), new StringArray("urn:li:schemaField:(urn:li:oldThing:"));
  }

  @Test
  public void testVersionSetsOfTheTypeAreFoundAndDeleted() {
    found("versionSet", "urn:li:versionSet:(vs1,oldThing)", "urn:li:versionSet:(vs2,oldthing)");

    // The search ignores case; the other spelling is another type, left alone.
    RetiredReferenceFindings findings =
        new VersionSetRecordLookup(searchService, this::delete).find(run(false));
    assertEquals(findings.found(), 1);
    assertEquals(findings.skipped(), 1);
    handle(run(false), new VersionSetRecordLookup(searchService, this::delete));
    assertEquals(deleted, List.of(UrnUtils.getUrn("urn:li:versionSet:(vs1,oldThing)")));
    Criterion criterion = assertFilter("versionSet", "urn", Condition.END_WITH);
    assertEquals(criterion.getValues(), new StringArray(",oldThing)"));
  }

  @Test
  public void testARecordThatAlsoNamesAnotherEntityIsKeptAndReported() {
    // The mixed incident isn't kept: IncidentEntitiesPlace removes the type's urn from it.
    found("incident", "urn:li:incident:only", "urn:li:incident:mixed");
    stored("urn:li:incident:only", "incidentInfo", incident(OLD_A));
    stored("urn:li:incident:mixed", "incidentInfo", incident(OLD_A, DATASET));
    found("assertion", "urn:li:assertion:mixed");
    // Asserts on the type, but its custom assertion's entity is a dataset.
    stored("urn:li:assertion:mixed", "assertionInfo", assertion(OLD_A, DATASET));
    IncidentRecordLookup incidents =
        new IncidentRecordLookup(searchService, null, aspectDao, this::delete);
    AssertionRecordLookup assertions =
        new AssertionRecordLookup(searchService, null, aspectDao, this::delete);
    RetiredTombstoneRun run = run(false);

    Optional<String> reason =
        new RetiredReferenceLookupsCheck(
                "referenceLookups", List.of(incidents, assertions), Set.of())
            .skipReason(run);

    assertEquals(reason, Optional.empty());
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.incidents.found"), "1");
    assertEquals(report.get("incidents.level"), "DELETE");
    assertFalse(report.containsKey("count.incidentsKept.found"));
    assertEquals(report.get("assertionsKept.level"), "SUPPORT");
    assertEquals(
        report.get("assertionsKept.sample.0.field"),
        "assertionInfo.customAssertion.entity: " + DATASET);
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(report);

    // Even if a handler ran, it would leave the mixed records alone.
    handle(run(false), incidents, assertions);
    assertEquals(deleted, List.of(UrnUtils.getUrn("urn:li:incident:only")));
  }

  @Test
  public void testRecordsNotAboutTheTypeAreLeftAlone() {
    found(
        "incident",
        "urn:li:incident:otherCase",
        "urn:li:incident:gone",
        "urn:li:incident:unreadable");
    stored("urn:li:incident:otherCase", "incidentInfo", incident("urn:li:oldthing:a"));
    rows.put(
        "urn:li:incident:unreadable incidentInfo",
        EntityAspect.builder()
            .urn("urn:li:incident:unreadable")
            .aspect("incidentInfo")
            .version(0)
            .metadata("{not json")
            .build());

    RetiredReferenceFindings findings =
        new IncidentRecordLookup(searchService, null, aspectDao, this::delete).find(run(false));

    assertEquals(findings.found(), 0);
    assertEquals(findings.skipped(), 2);
    assertEquals(findings.failed(), 1);
  }

  @Test
  public void testReportOnlyDeletesNothing() {
    found("incident", "urn:li:incident:only");
    stored("urn:li:incident:only", "incidentInfo", incident(OLD_A));
    IncidentRecordLookup lookup =
        new IncidentRecordLookup(searchService, null, aspectDao, this::delete);
    RetiredTombstoneRun run = run(true);

    assertEquals(
        new RetiredReferenceLookupsCheck("referenceLookups", List.of(lookup), Set.of())
            .skipReason(run),
        Optional.empty());
    handle(run, lookup);

    assertTrue(deleted.isEmpty());
    assertEquals(run.getReport().get("count.incidents.found"), "1");
    assertFalse(run.getReport().containsKey("count.incidents.deleted"));
  }

  @Test
  public void testAChangedRolloutSkipsTheTombstoneBeforeTheFirstDelete() {
    found("incident", "urn:li:incident:only");
    stored("urn:li:incident:only", "incidentInfo", incident(OLD_A));
    RolloutFinishedCheck rollout = mock(RolloutFinishedCheck.class);
    when(rollout.recheck(any())).thenReturn(Optional.of("a new rollout started"));
    doCallRealMethod().when(rollout).requireStillFinished(any());
    DeleteRetiredRecordsHandler handler =
        new DeleteRetiredRecordsHandler(
            List.of(new IncidentRecordLookup(searchService, null, aspectDao, this::delete)),
            rollout,
            new RetiredWriterPool(1, millis -> {}, () -> 0L));
    RetiredTombstoneRun run = run(false);

    RetiredTombstoneSkippedException e =
        expectThrows(RetiredTombstoneSkippedException.class, () -> handler.handle(run));

    assertEquals(e.getReason(), "a new rollout started");
    assertTrue(deleted.isEmpty());
    assertEquals(run.getReport().get("count.incidents.deleted"), "0");
  }

  @Test
  public void testARecordItCantReadIsTheDeleteError() {
    found("incident", "urn:li:incident:unreadable");
    rows.put(
        "urn:li:incident:unreadable incidentInfo",
        EntityAspect.builder()
            .urn("urn:li:incident:unreadable")
            .aspect("incidentInfo")
            .version(0)
            .metadata("{not json")
            .build());
    RetiredTombstoneRun run = run(false);

    expectThrows(
        IllegalStateException.class,
        () -> handle(run, new IncidentRecordLookup(searchService, null, aspectDao, this::delete)));

    assertEquals(run.getReport().get("count.incidents.failed"), "1");
    assertEquals(
        run.getReport().get("incidents.deleteError"), "urn:li:incident:unreadable: unreadable");
  }

  @Test
  public void testAFailedDeleteIsReportedAndFailsTheHandlerOnceEveryLookupRan() {
    found("incident", "urn:li:incident:a", "urn:li:incident:b");
    stored("urn:li:incident:a", "incidentInfo", incident(OLD_A));
    stored("urn:li:incident:b", "incidentInfo", incident(OLD_A));
    found("assertion", "urn:li:assertion:s1");
    stored("urn:li:assertion:s1", "assertionInfo", assertion(OLD_A, OLD_A));
    failing.add(UrnUtils.getUrn("urn:li:incident:a"));
    RetiredTombstoneRun run = run(false);

    // Failing keeps the type's own data, edges included, so the record isn't left without them.
    expectThrows(
        IllegalStateException.class,
        () ->
            handle(
                run,
                new IncidentRecordLookup(searchService, null, aspectDao, this::delete),
                new AssertionRecordLookup(searchService, null, aspectDao, this::delete)));

    assertEquals(
        deleted,
        List.of(UrnUtils.getUrn("urn:li:incident:b"), UrnUtils.getUrn("urn:li:assertion:s1")));
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.incidents.deleted"), "1");
    assertEquals(report.get("count.incidents.failed"), "1");
    assertEquals(
        report.get("incidents.deleteError"),
        "urn:li:incident:a: IllegalStateException: delete refused");
    assertEquals(report.get("count.assertions.deleted"), "1");
    assertEquals(report.get("count.assertions.failed"), "0");
    // The rollout was rechecked before the first delete; that check writes its own keys.
    assertTrue(report.containsKey(RolloutFinishedCheck.ROLLOUT_KEY));
    Map<String, String> handlerKeys = new HashMap<>(report);
    handlerKeys.remove(RolloutFinishedCheck.ROLLOUT_KEY);
    handlerKeys.remove(RolloutFinishedCheck.ROLLOUT_DETAIL_KEY);
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(handlerKeys);
  }

  @Test
  public void testARecordFoundOnlyByAGraphEdgeIsDecidedAndDeleted() throws Exception {
    // Their search documents were rewritten without the urn; their edges and rows still name it.
    edgePages.add(
        List.of("urn:li:incident:stripped", "urn:li:incident:stripped", "urn:li:incident:dataset"));
    stored("urn:li:incident:stripped", "incidentInfo", incident(OLD_A, OLD_COLUMN));
    stored("urn:li:incident:dataset", "incidentInfo", incident(DATASET));
    IncidentRecordLookup lookup =
        new IncidentRecordLookup(searchService, graph(), aspectDao, this::delete);

    RetiredReferenceFindings findings = lookup.find(run(false));
    assertEquals(findings.found(), 1);
    assertEquals(findings.skipped(), 1);
    handle(run(false), lookup);

    assertEquals(deleted, List.of(UrnUtils.getUrn("urn:li:incident:stripped")));
    JsonNode filters =
        MAPPER.readTree(graphQueries.get(0).query().toString()).path("bool").path("filter");
    assertEquals(
        filters.get(0).path("term").path("source.entityType").path("value").asText(), "incident");
    assertEquals(
        filters.get(1).path("terms").path("relationshipType").get(0).asText(), "IncidentOn");
    JsonNode destinations = filters.get(2).path("bool").path("should");
    assertEquals(
        destinations.get(0).path("term").path("destination.entityType").path("value").asText(),
        TYPE);
    assertEquals(
        destinations.get(1).path("prefix").path("destination.urn").path("value").asText(),
        "urn:li:schemaField:(urn:li:oldThing:");
  }

  @Test
  public void testARecordFoundByBothSearchAndGraphEdgesCountsOnce() {
    found("assertion", "urn:li:assertion:a");
    stored("urn:li:assertion:a", "assertionInfo", assertion(OLD_A, OLD_A));
    stored("urn:li:assertion:b", "assertionInfo", assertion(OLD_COLUMN, OLD_COLUMN));
    edgePages.add(Collections.nCopies(RetiredPaging.PAGE_SIZE, "urn:li:assertion:a"));
    edgePages.add(List.of("urn:li:assertion:a", "urn:li:assertion:b"));

    assertFoundAndDeleted(
        new AssertionRecordLookup(searchService, graph(), aspectDao, this::delete),
        "urn:li:assertion:a",
        "urn:li:assertion:b");
    // The second page starts after the first page's last edge.
    assertEquals(graphQueries.get(1).searchAfter(), new Object[] {"urn:li:assertion:a", "rel", 0});
  }

  @Test
  public void testWithoutAGraphIndexOnlySearchFindsRecords() {
    found("incident", "urn:li:incident:searched");
    stored("urn:li:incident:searched", "incidentInfo", incident(OLD_A));
    edgePages.add(List.of("urn:li:incident:stripped"));
    stored("urn:li:incident:stripped", "incidentInfo", incident(OLD_A));

    assertFoundAndDeleted(
        new IncidentRecordLookup(searchService, null, aspectDao, this::delete),
        "urn:li:incident:searched");
    assertTrue(graphQueries.isEmpty());
  }

  @Test
  public void testRenewsTheLockBetweenPages() {
    pagesByEntity.put(
        "schemaField",
        List.of(
            List.of("urn:li:schemaField:(urn:li:oldThing:a,c1)"),
            List.of("urn:li:schemaField:(urn:li:oldThing:a,c2)")));
    AtomicInteger renewals = new AtomicInteger();
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            OP_CONTEXT,
            "run-1",
            RetiredTombstone.ofEntityType(TYPE, false),
            false,
            Map.of(),
            () -> {
              renewals.incrementAndGet();
              return true;
            });

    handle(run, new SchemaFieldRecordLookup(searchService, this::delete));

    assertEquals(deleted.size(), 2);
    assertEquals(renewals.get(), 1);
  }

  @Test
  public void testParallelDeletesRecordWhatOneWriterRecords() {
    List<String> incidents = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      String urn = "urn:li:incident:i" + i;
      incidents.add(urn);
      stored(urn, "incidentInfo", incident(OLD_A));
    }
    pagesByEntity.put("incident", List.of(incidents.subList(0, 7), incidents.subList(7, 12)));
    failing.add(UrnUtils.getUrn("urn:li:incident:i3"));
    failing.add(UrnUtils.getUrn("urn:li:incident:i9"));
    Map<String, String> serial = reportOfDeletes(1);
    Set<Urn> serialDeleted = Set.copyOf(deleted);

    for (int attempt = 0; attempt < 20; attempt++) {
      assertEquals(reportOfDeletes(4), serial);
      assertEquals(Set.copyOf(deleted), serialDeleted);
    }
    assertEquals(serial.get("count.incidents.deleted"), "10");
    assertEquals(serial.get("count.incidents.failed"), "2");
    assertEquals(
        serial.get("incidents.deleteError"),
        "urn:li:incident:i3: IllegalStateException: delete refused");
  }

  @Test
  public void testEveryRecordIsDeletedBeforeTheNextHandlerRuns() {
    writers = 4;
    List<String> columns = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      columns.add("urn:li:schemaField:(urn:li:oldThing:a,c" + i + ")");
    }
    pagesByEntity.put("schemaField", List.of(columns.subList(0, 5), columns.subList(5, 8)));
    RetiredRecordLookup slowDeletes =
        new SchemaFieldRecordLookup(
            searchService,
            (opContext, urn) -> {
              try {
                Thread.sleep(20);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              delete(opContext, urn);
            });
    List<Integer> deletedWhenReferencesStart = new ArrayList<>();
    RetiredTombstoneHandler references =
        RemoveRetiredReferencesHandler.builder()
            .places(
                List.of(
                    new RemoveRetiredReferencesHandlerTest.FakePlace("relationships")
                        .page(
                            new RetiredReferencePlace.Referrer(
                                new RetiredReferencePlace.AspectRef(
                                    UrnUtils.getUrn(DATASET), "ownership"),
                                List.of("ownership.owners.owner"),
                                List.of("/owners/*/owner"),
                                RetiredReferencePlace.Removal.EDIT,
                                null,
                                null))))
            .writer(
                TestRemovers.of(
                    (opContext, urn, aspectName, edit) -> {
                      deletedWhenReferencesStart.add(deleted.size());
                      return new RetiredReferenceRemover.Result(
                          RetiredReferenceRemover.Outcome.REMOVED, 0, null);
                    }))
            .entityService(mock(EntityService.class))
            .entityDeleter(mock(RetiredRecordDeleter.class))
            .rolloutFinishedCheck(inCombinedJob())
            .writeDelayMs(0)
            .writerPool(new RetiredWriterPool(4, millis -> {}, () -> 0L))
            .build();
    RetiredTombstoneRun run = run(false);

    // As the step runs them: the records handler (order 50), then the references one (order 60).
    for (RetiredTombstoneHandler handler :
        List.of(
            new DeleteRetiredRecordsHandler(
                List.of(slowDeletes),
                inCombinedJob(),
                new RetiredWriterPool(writers, millis -> {}, () -> 0L)),
            references)) {
      handler.handle(run);
    }

    assertEquals(deletedWhenReferencesStart, List.of(columns.size()));
  }

  private Map<String, String> reportOfDeletes(int writerCount) {
    writers = writerCount;
    deleted.clear();
    RetiredTombstoneRun run = run(false);
    // Records left behind fail the tombstone, after every lookup has run and reported.
    expectThrows(
        IllegalStateException.class,
        () -> handle(run, new IncidentRecordLookup(searchService, null, aspectDao, this::delete)));
    return run.getReport();
  }

  private void assertFoundAndDeleted(RetiredRecordLookup lookup, String... urns) {
    RetiredReferenceFindings findings = lookup.find(run(false));
    assertEquals(findings.found(), urns.length);
    assertTrue(findings.kept() == null || findings.kept().found() == 0);
    assertEquals(findings.samples().get(0).urn(), urns[0]);

    RetiredTombstoneRun run = run(false);
    handle(run, lookup);

    assertEquals(deleted, List.of(urns).stream().map(UrnUtils::getUrn).toList());
    assertEquals(
        run.getReport().get("count." + lookup.id() + ".deleted"), String.valueOf(urns.length));
    assertEquals(run.getReport().get("count." + lookup.id() + ".failed"), "0");
  }

  private Criterion assertFilter(String entity, String field, Condition condition) {
    Criterion criterion = filtersByEntity.get(entity).getOr().get(0).getAnd().get(0);
    assertEquals(criterion.getField(), field);
    assertEquals(criterion.getCondition(), condition);
    if (condition == Condition.START_WITH && !"urn".equals(field)) {
      assertEquals(
          criterion.getValues(),
          new StringArray("urn:li:oldThing:", "urn:li:schemaField:(urn:li:oldThing:"));
    }
    return criterion;
  }

  private void handle(RetiredTombstoneRun run, RetiredRecordLookup... lookups) {
    new DeleteRetiredRecordsHandler(
            List.of(lookups),
            inCombinedJob(),
            new RetiredWriterPool(writers, millis -> {}, () -> 0L))
        .handle(run);
  }

  private void delete(OperationContext opContext, Urn urn) {
    if (failing.contains(urn)) {
      throw new IllegalStateException("delete refused");
    }
    deleted.add(urn);
  }

  /**
   * Answers the edge queries from {@link #edgePages}, a page per {@code search_after}; each edge's
   * sort values end with its page.
   */
  private GraphIndexSearch graph() {
    return (opContext, source) -> {
      graphQueries.add(source);
      Object[] after = source.searchAfter();
      int page = after == null ? 0 : (Integer) after[2] + 1;
      List<String> sourceUrns = page < edgePages.size() ? edgePages.get(page) : List.of();
      SearchHit[] hits = new SearchHit[sourceUrns.size()];
      for (int i = 0; i < hits.length; i++) {
        hits[i] = new SearchHit(i);
        hits[i].sourceRef(
            new BytesArray(
                ("{\"source\": {\"urn\": \"" + sourceUrns.get(i) + "\"}}")
                    .getBytes(StandardCharsets.UTF_8)));
        hits[i].sortValues(
            new Object[] {sourceUrns.get(i), "rel", page},
            new DocValueFormat[] {DocValueFormat.RAW, DocValueFormat.RAW, DocValueFormat.RAW});
      }
      SearchResponse response = mock(SearchResponse.class);
      when(response.getHits()).thenReturn(new SearchHits(hits, null, 1f));
      return response;
    };
  }

  private void found(String entity, String... urns) {
    pagesByEntity.put(entity, List.of(List.of(urns)));
  }

  private void stored(String urn, String aspect, RecordTemplate value) {
    rows.put(
        urn + " " + aspect,
        EntityAspect.builder()
            .urn(urn)
            .aspect(aspect)
            .version(0)
            .metadata(RecordUtils.toJsonString(value))
            .build());
  }

  /** As stored: the urns are kept as written, of any type. */
  private static IncidentInfo incident(String... entities) {
    IncidentInfo info =
        new IncidentInfo()
            .setType(IncidentType.OPERATIONAL)
            .setStatus(new IncidentStatus().setState(IncidentState.ACTIVE).setLastUpdated(stamp()))
            .setCreated(stamp());
    info.setEntities(new UrnArray(List.of(entities).stream().map(UrnUtils::getUrn).toList()));
    return info;
  }

  private static AssertionInfo assertion(String entityUrn, String customEntity) {
    return new AssertionInfo()
        .setType(AssertionType.CUSTOM)
        .setEntityUrn(UrnUtils.getUrn(entityUrn))
        .setCustomAssertion(
            new CustomAssertionInfo().setType("custom").setEntity(UrnUtils.getUrn(customEntity)));
  }

  private static AuditStamp stamp() {
    return new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn(ACTOR));
  }

  private static RetiredTombstoneRun run(boolean reportOnly) {
    return new RetiredTombstoneRun(
        OP_CONTEXT,
        "run-1",
        RetiredTombstone.ofEntityType(TYPE, false),
        reportOnly,
        Map.of(),
        () -> true);
  }

  /** Lets deletes through without Kubernetes. */
  static RolloutFinishedCheck inCombinedJob() {
    return RolloutFinishedCheck.builder()
        .deploymentSelectors(List.of())
        .requiredDeploymentSelectors(List.of())
        .waitMs(0)
        .pollMs(1)
        .progressLogIntervalMs(1)
        .inCombinedJob(true)
        .onKubernetes(false)
        .accessorSupplier(Optional::empty)
        .namespaceSupplier(() -> "default")
        .clock(() -> 0L)
        .sleeper(millis -> {})
        .build();
  }
}
