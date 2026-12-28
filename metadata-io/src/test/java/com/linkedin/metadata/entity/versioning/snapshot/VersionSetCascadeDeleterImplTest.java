package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.ASSERTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.DatasetColumns;
import com.linkedin.metadata.entity.DeleteCeiling;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.RollbackRunResult;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.versioning.VersionSetDeleteResult;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.service.HardDeleteDispatcher;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Runs the cascade against an in-memory store that its deletes really change, with a graph and a
 * search index that only know what each test tells them.
 */
public class VersionSetCascadeDeleterImplTest {

  private static final Urn SET = UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)");
  private static final Urn OTHER_SET = UrnUtils.getUrn("urn:li:versionSet:(other,dataset)");
  private static final Urn HEAD = dataset("cascade.orders");
  private static final Urn SNAPSHOT_ONE = dataset("cascade.orders~1");
  private static final Urn SNAPSHOT_TWO = dataset("cascade.orders~2");
  private static final Urn COLUMN_COPY =
      SchemaFieldUtils.generateSchemaFieldUrn(SNAPSHOT_ONE, "id");
  private static final Urn ASSERTION_SNAPSHOT = UrnUtils.getUrn("urn:li:assertion:cascade-rows~1");
  private static final Urn LIVE_ASSERTION = UrnUtils.getUrn("urn:li:assertion:cascade-rows~live");

  /** Stored aspects by entity; an entity exists while it has an entry. */
  private final Map<Urn, Map<String, RecordTemplate>> stored = new HashMap<>();

  /** Entities whose key row carries the snapshot marker. */
  private final Set<Urn> marked = new HashSet<>();

  private final List<Urn> deleted = new ArrayList<>();
  private final Map<Urn, OperationContext> deletedAs = new HashMap<>();
  private final List<Urn> graphMembers = new ArrayList<>();
  private final List<Urn> searchMembers = new ArrayList<>();
  private final Map<Urn, Urn> assertedEntity = new HashMap<>();
  private Urn failOn;

  /** Bumped by every write to the set, like the version of its stored properties. */
  private long setVersion;

  /** Changes when the set is deleted and created again. */
  private long setCreatedOn;

  /** Runs once, right before the next delete of the set. */
  private Runnable beforeSetDelete;

  private HardDeleteService hardDeleteService;

  private OperationContext caller;
  private VersionSetCascadeDeleterImpl deleter;

  /** Names no other test uses: the marker cache is shared by every test in the JVM. */
  private static Urn dataset(String name) {
    return UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + name + ",PROD)");
  }

  @BeforeMethod
  public void setup() {
    List.of(stored, deletedAs, assertedEntity).forEach(Map::clear);
    List.of(deleted, graphMembers, searchMembers).forEach(List::clear);
    marked.clear();
    failOn = null;
    setVersion = 1;
    setCreatedOn = 1;
    beforeSetDelete = () -> {};

    store(
        SET,
        VERSION_SET_PROPERTIES_ASPECT_NAME,
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setHead(HEAD)
            .setUrnKeyField("name")
            .setLastServerLabel(2L)
            .setLatest(SNAPSHOT_TWO));
    storeMember(HEAD, SET);
    storeSnapshot(SNAPSHOT_ONE, SET);
    storeSnapshot(SNAPSHOT_TWO, SET);
    store(
        SNAPSHOT_ONE,
        SCHEMA_METADATA_ASPECT_NAME,
        new SchemaMetadata()
            .setFields(
                new SchemaFieldArray(
                    new SchemaField().setFieldPath("id"),
                    new SchemaField().setFieldPath("not_copied"))));
    store(COLUMN_COPY, STATUS_ASPECT_NAME, new Status().setRemoved(false));

    final SearchRetriever searchRetriever = mock(SearchRetriever.class);
    when(searchRetriever.scroll(any(), any(), any(), any(), any(), any()))
        .thenAnswer(inv -> searchPage(inv.getArgument(0), inv.getArgument(1), inv.getArgument(4)));
    final OperationContext base = TestOperationContexts.systemContextNoSearchAuthorization();
    final OperationContext system =
        base.toBuilder()
            .retrieverContext(
                RetrieverContext.builder()
                    .aspectRetriever(aspectRetriever())
                    .cachingAspectRetriever(mock(CachingAspectRetriever.class))
                    .graphRetriever(GraphRetriever.EMPTY)
                    .searchRetriever(searchRetriever)
                    .build())
            .build(base.getSessionActorContext(), false);
    caller =
        TestOperationContexts.userContextNoSearchAuthorization(
            UrnUtils.getUrn("urn:li:corpuser:caller"));
    final EntityService<?> entityService = entityService();
    hardDeleteService = mock(HardDeleteService.class);
    when(hardDeleteService.deleteEntity(any(), any()))
        .thenAnswer(inv -> entityService.deleteUrn(inv.getArgument(0), inv.<Urn>getArgument(1)));
    // As with hardDelete.delete-columns-enabled on.
    when(hardDeleteService.deleteColumnsOf(any(), any(), any()))
        .thenAnswer(
            inv -> {
              final Set<Urn> columns =
                  DatasetColumns.existing(entityService, inv.getArgument(0), inv.getArgument(1));
              columns.forEach(column -> entityService.deleteUrn(inv.getArgument(0), column));
              return columns.size();
            });
    deleter =
        new VersionSetCascadeDeleterImpl(entityService, graphService(), hardDeleteService, system);
  }

  private void store(Urn urn, String aspectName, RecordTemplate aspect) {
    stored.computeIfAbsent(urn, k -> new HashMap<>()).put(aspectName, aspect);
  }

  private void storeMember(Urn urn, Urn versionSet) {
    store(
        urn,
        VERSION_PROPERTIES_ASPECT_NAME,
        new VersionProperties()
            .setVersionSet(versionSet)
            .setVersion(new VersionTag().setVersionTag("x"))
            .setSortId("AAAAAAAA")
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB));
  }

  private void storeSnapshot(Urn urn, Urn versionSet) {
    storeMember(urn, versionSet);
    marked.add(urn);
  }

  private void storeAssertion(Urn assertion, Urn target) {
    store(assertion, STATUS_ASPECT_NAME, new Status().setRemoved(false));
    assertedEntity.put(assertion, target);
  }

  private AspectRetriever aspectRetriever() {
    final AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getEntityRegistry()).thenReturn(TestOperationContexts.defaultEntityRegistry());
    when(retriever.getLatestSystemAspects(any(), anyMap()))
        .thenAnswer(inv -> keyRows(inv.getArgument(1)));
    when(retriever.getLatestAspectObject(any(), any(Urn.class), anyString()))
        .thenAnswer(inv -> aspect(inv.getArgument(1), inv.getArgument(2)));
    when(retriever.getLatestAspectObjects(any(), anySet(), anySet()))
        .thenAnswer(
            inv -> {
              final Map<Urn, Map<String, Aspect>> result = new HashMap<>();
              for (Urn urn : inv.<Set<Urn>>getArgument(1)) {
                for (String name : inv.<Set<String>>getArgument(2)) {
                  final Aspect aspect = aspect(urn, name);
                  if (aspect != null) {
                    result.computeIfAbsent(urn, k -> new HashMap<>()).put(name, aspect);
                  }
                }
              }
              return result;
            });
    return retriever;
  }

  private Map<Urn, Map<String, SystemAspect>> keyRows(Map<Urn, Set<String>> request) {
    final Map<Urn, Map<String, SystemAspect>> result = new HashMap<>();
    request.forEach(
        (urn, keyAspect) -> {
          if (stored.containsKey(urn)) {
            final SystemMetadata metadata = new SystemMetadata();
            if (marked.contains(urn)) {
              VersionSnapshotMarker.mark(metadata, urn);
            }
            final SystemAspect row = mock(SystemAspect.class);
            when(row.getSystemMetadata()).thenReturn(metadata);
            result.put(urn, Map.of(keyAspect.iterator().next(), row));
          }
        });
    return result;
  }

  private Aspect aspect(Urn urn, String aspectName) {
    final RecordTemplate aspect = stored.getOrDefault(urn, Map.of()).get(aspectName);
    return aspect == null ? null : new Aspect(aspect.data());
  }

  private EntityService<?> entityService() {
    final EntityService<?> entityService = mock(EntityService.class);
    when(entityService.exists(any(OperationContext.class), any(Urn.class), anyBoolean()))
        .thenAnswer(inv -> stored.containsKey(inv.<Urn>getArgument(1)));
    when(entityService.exists(any(OperationContext.class), anyCollection(), anyBoolean()))
        .thenAnswer(
            inv -> {
              final Set<Urn> found = new HashSet<>(inv.<Collection<Urn>>getArgument(1));
              found.retainAll(stored.keySet());
              return found;
            });
    when(entityService.getLatestAspectsForUrn(any(), any(Urn.class), anySet(), anyBoolean()))
        .thenAnswer(inv -> stored.getOrDefault(inv.<Urn>getArgument(1), Map.of()));
    when(entityService.deleteUrn(any(OperationContext.class), any(Urn.class)))
        .thenAnswer(inv -> hardDelete(inv.getArgument(0), inv.getArgument(1)));
    when(entityService.captureDeleteCeiling(any(), any(Urn.class)))
        .thenAnswer(
            inv ->
                stored.containsKey(inv.<Urn>getArgument(1))
                    ? Optional.of(
                        new DeleteCeiling(Map.of("versionSetProperties", setVersion), setCreatedOn))
                    : Optional.empty());
    when(entityService.deleteUrn(any(), any(Urn.class), any(DeleteCeiling.class)))
        .thenAnswer(
            inv -> {
              final Runnable concurrentWrite = beforeSetDelete;
              beforeSetDelete = () -> {};
              concurrentWrite.run();
              final long bound =
                  inv.<DeleteCeiling>getArgument(2).aspectVersions().get("versionSetProperties");
              return bound == setVersion
                  ? hardDelete(inv.getArgument(0), inv.getArgument(1))
                  : new RollbackRunResult(List.of(), 0, List.of());
            });
    doAnswer(
            inv -> {
              stored.get(UrnUtils.getUrn(inv.getArgument(1))).remove(inv.<String>getArgument(2));
              return Optional.empty();
            })
        .when(entityService)
        .deleteAspect(any(), anyString(), anyString(), anyMap(), anyBoolean());
    return entityService;
  }

  private RollbackRunResult hardDelete(OperationContext opContext, Urn urn) {
    if (urn.equals(failOn)) {
      throw new IllegalStateException("storage down");
    }
    stored.remove(urn);
    deleted.add(urn);
    deletedAs.put(urn, opContext);
    return new RollbackRunResult(List.of(), 1, List.of());
  }

  private GraphService graphService() {
    final GraphService graphService = mock(GraphService.class);
    when(graphService.scrollRelatedEntities(
            any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), anyInt(), any(),
            any()))
        .thenAnswer(
            inv -> {
              final List<RelatedEntities> edges =
                  graphMembers.stream()
                      .map(
                          member ->
                              new RelatedEntities(
                                  "VersionOf",
                                  member.toString(),
                                  SET.toString(),
                                  RelationshipDirection.INCOMING,
                                  null))
                      .collect(Collectors.toList());
              return new RelatedEntitiesScrollResult(edges.size(), edges.size(), null, edges);
            });
    return graphService;
  }

  private ScrollResult searchPage(List<String> entityTypes, Filter filter, List<?> sort) {
    // The real retriever copies the sort list, so null must never be passed.
    Objects.requireNonNull(sort, "sortCriteria");
    final List<Urn> hits =
        entityTypes.equals(List.of(ASSERTION_ENTITY_NAME))
            ? assertedEntity.keySet().stream()
                .filter(assertion -> asksFor(filter, "entity", assertedEntity.get(assertion)))
                .collect(Collectors.toList())
            : searchMembers;
    return new ScrollResult()
        .setNumEntities(hits.size())
        .setEntities(
            new SearchEntityArray(
                hits.stream()
                    .map(hit -> new SearchEntity().setEntity(hit))
                    .collect(Collectors.toList())));
  }

  private static boolean asksFor(Filter filter, String field, Urn value) {
    return filter.getOr().stream()
        .flatMap(or -> or.getAnd().stream())
        .filter(criterion -> field.equals(criterion.getField()))
        .map(Criterion::getValues)
        .anyMatch(values -> values.contains(value.toString()));
  }

  @Test
  public void deletesEverySnapshotAndLeavesHeadUnversionedEvenWhenTheIndexesLag() {
    // Neither index knows the snapshots; the set's naming rule does.
    final VersionSetDeleteResult result = deleter.delete(caller, SET, false, HEAD);

    assertEquals(stored.keySet(), Set.of(HEAD));
    assertNull(aspect(HEAD, VERSION_PROPERTIES_ASPECT_NAME));
    assertEquals(deleted.get(deleted.size() - 1), SET);
    assertEquals(Set.copyOf(result.deletedSnapshots()), Set.of(SNAPSHOT_ONE, SNAPSHOT_TWO));
    assertEquals(result.deletedColumnCopies(), 1);
    assertEquals(result.headUrn(), HEAD);
    assertFalse(result.headDeleted());
  }

  /** Each dataset snapshot's copies go as a dataset's columns do, bounded by its own versions. */
  @Test
  public void aSnapshotsColumnCopiesGoThroughTheDatasetColumnDelete() {
    deleter.delete(caller, SET, false, HEAD);

    for (Urn snapshot : List.of(SNAPSHOT_ONE, SNAPSHOT_TWO)) {
      verify(hardDeleteService)
          .deleteColumnsOf(any(), eq(snapshot), argThat(versions -> versions.isPresent()));
    }
  }

  /** With column deletes off, deleteColumnsOf deletes nothing and the copies stay. */
  @Test
  public void theColumnCopiesStayWhenColumnDeletesAreOff() {
    doReturn(0).when(hardDeleteService).deleteColumnsOf(any(), any(), any());

    final VersionSetDeleteResult result = deleter.delete(caller, SET, false, HEAD);

    assertEquals(stored.keySet(), Set.of(HEAD, COLUMN_COPY));
    assertEquals(result.deletedColumnCopies(), 0);
  }

  @Test
  public void findsSnapshotsWithCallerLabelsThroughTheGraphAndSearch() {
    final Urn fromGraph = dataset("cascade.orders~v1_0");
    final Urn fromSearch = dataset("cascade.orders~v2_0");
    storeSnapshot(fromGraph, SET);
    storeSnapshot(fromSearch, SET);
    graphMembers.add(fromGraph);
    searchMembers.add(fromSearch);

    deleter.delete(caller, SET, false, HEAD);

    assertEquals(stored.keySet(), Set.of(HEAD));
  }

  @Test
  public void leavesASnapshotOfAnotherSetAlone() {
    final Urn otherSnapshot = dataset("cascade.customers~1");
    storeSnapshot(otherSnapshot, OTHER_SET);
    graphMembers.add(otherSnapshot);
    searchMembers.add(otherSnapshot);

    final VersionSetDeleteResult result = deleter.delete(caller, SET, false, HEAD);

    assertEquals(stored.keySet(), Set.of(HEAD, otherSnapshot));
    assertFalse(result.deletedSnapshots().contains(otherSnapshot));
  }

  @Test
  public void deleteHeadDeletesHeadToo() {
    final VersionSetDeleteResult result = deleter.delete(caller, SET, true, HEAD);

    assertEquals(stored.keySet(), Set.of());
    assertTrue(result.headDeleted());
  }

  @Test
  public void aQueuedCascadeDeletesNothingHere() {
    when(hardDeleteService.offerVersionSet(caller, SET, HEAD, true))
        .thenReturn(HardDeleteDispatcher.Outcome.QUEUED);

    final VersionSetDeleteResult result = deleter.delete(caller, SET, true, HEAD);

    assertEquals(result, VersionSetDeleteResult.queued(SET, HEAD));
    assertEquals(deleted, List.of());
    assertNotNull(aspect(HEAD, VERSION_PROPERTIES_ASPECT_NAME));
  }

  @Test
  public void aDeclinedCascadeRunsHere() {
    when(hardDeleteService.offerVersionSet(any(), any(), any(), anyBoolean()))
        .thenReturn(HardDeleteDispatcher.Outcome.DECLINED);

    final VersionSetDeleteResult result = deleter.delete(caller, SET, false, HEAD);

    assertFalse(result.queued());
    assertEquals(stored.keySet(), Set.of(HEAD));
  }

  /** Deleting again could remove a set created since under the same URN. */
  @Test
  public void aCascadeReportedAsDoneIsNotRunAgain() {
    when(hardDeleteService.offerVersionSet(any(), any(), any(), anyBoolean()))
        .thenReturn(HardDeleteDispatcher.Outcome.DONE);

    expectThrows(IllegalStateException.class, () -> deleter.delete(caller, SET, true, HEAD));

    assertEquals(deleted, List.of());
  }

  /** The caller must hear of a refusal, which a delete that runs later could not tell them. */
  @Test
  public void aRefusedCascadeIsNotOffered() {
    doThrow(new IllegalStateException("refused"))
        .when(hardDeleteService)
        .validateDelete(any(), eq(HEAD));

    expectThrows(IllegalStateException.class, () -> deleter.delete(caller, SET, true, HEAD));
    expectThrows(
        VersionSnapshotException.class, () -> deleter.delete(caller, SET, false, SNAPSHOT_ONE));

    verify(hardDeleteService, never()).offerVersionSet(any(), any(), any(), anyBoolean());
  }

  @Test
  public void deletesOnlyTheAssertionSnapshotsThatTargetADeletedSnapshot() {
    final Urn otherAssertionSnapshot = UrnUtils.getUrn("urn:li:assertion:cascade-rows~9");
    storeAssertion(ASSERTION_SNAPSHOT, SNAPSHOT_ONE);
    storeAssertion(otherAssertionSnapshot, dataset("cascade.customers~1"));
    marked.add(ASSERTION_SNAPSHOT);
    marked.add(otherAssertionSnapshot);
    // A stale index entry can name an assertion that is not a snapshot.
    storeAssertion(LIVE_ASSERTION, SNAPSHOT_ONE);

    deleter.delete(caller, SET, false, HEAD);

    assertEquals(stored.keySet(), Set.of(HEAD, otherAssertionSnapshot, LIVE_ASSERTION));
    assertTrue(deleted.indexOf(ASSERTION_SNAPSHOT) < deleted.indexOf(SNAPSHOT_ONE));
  }

  @Test
  public void aSecondCallFinishesADeleteThatStoppedAtAnyStep() {
    for (Urn stoppedAt : List.of(COLUMN_COPY, ASSERTION_SNAPSHOT, SNAPSHOT_ONE, HEAD, SET)) {
      setup();
      storeAssertion(ASSERTION_SNAPSHOT, SNAPSHOT_ONE);
      marked.add(ASSERTION_SNAPSHOT);
      failOn = stoppedAt;
      expectThrows(IllegalStateException.class, () -> deleter.delete(caller, SET, true, HEAD));
      assertTrue(stored.containsKey(SET), "stopped at " + stoppedAt);

      failOn = null;
      deleter.delete(caller, SET, true, HEAD);

      assertEquals(stored.keySet(), Set.of(), "stopped at " + stoppedAt);
    }
  }

  @Test
  public void deleteHeadStillDeletesAHeadThatAnEarlierRunUnversioned() {
    failOn = SET;
    expectThrows(IllegalStateException.class, () -> deleter.delete(caller, SET, false, HEAD));
    assertNull(aspect(HEAD, VERSION_PROPERTIES_ASPECT_NAME));
    failOn = null;

    assertTrue(deleter.delete(caller, SET, true, HEAD).headDeleted());

    assertEquals(stored.keySet(), Set.of());
  }

  @Test
  public void deletesAsTheCallerExceptAssertionSnapshots() {
    storeAssertion(ASSERTION_SNAPSHOT, SNAPSHOT_ONE);
    marked.add(ASSERTION_SNAPSHOT);

    deleter.delete(caller, SET, true, HEAD);

    // Deleting an assertion needs a privilege on its target, which the caller may not have.
    assertTrue(deletedAs.get(ASSERTION_SNAPSHOT).isSystemAuth());
    for (Urn urn : List.of(SNAPSHOT_ONE, COLUMN_COPY, HEAD, SET)) {
      assertEquals(
          deletedAs.get(urn).getAuditStamp().getActor(), caller.getAuditStamp().getActor());
    }
    // HEAD goes as in any other delete; everything else needs to pass the snapshot write rules.
    assertFalse(VersionSnapshotWriters.isExempt(deletedAs.remove(HEAD)));
    for (OperationContext context : deletedAs.values()) {
      assertEquals(
          VersionSnapshotWriters.exemptWriter(context),
          VersionSnapshotWriters.DELETE_VERSION_SET_WRITER);
    }
  }

  @Test
  public void aSnapshotCreatedWhileTheSetIsDeletedGoesToo() {
    final Urn late = dataset("cascade.orders~3");
    beforeSetDelete =
        () -> {
          storeMember(HEAD, SET);
          storeSnapshot(late, SET);
          ((VersionSetProperties) stored.get(SET).get(VERSION_SET_PROPERTIES_ASPECT_NAME))
              .setLastServerLabel(3L)
              .setLatest(late);
          setVersion++;
        };

    final VersionSetDeleteResult result = deleter.delete(caller, SET, false, HEAD);

    assertEquals(stored.keySet(), Set.of(HEAD));
    assertNull(aspect(HEAD, VERSION_PROPERTIES_ASPECT_NAME));
    assertTrue(result.deletedSnapshots().contains(late));
  }

  @Test
  public void aSetThatNeverStopsChangingIsLeftForALaterCall() {
    final Runnable[] write = new Runnable[1];
    write[0] =
        () -> {
          setVersion++;
          beforeSetDelete = write[0];
        };
    beforeSetDelete = write[0];

    assertEquals(refusalOf(HEAD), VersionSnapshotException.Code.HEAD_MODIFIED);

    assertTrue(stored.containsKey(SET));
  }

  @Test
  public void aSetWithoutAHeadIsRefused() {
    store(
        SET,
        VERSION_SET_PROPERTIES_ASPECT_NAME,
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setLatest(HEAD));

    assertEquals(refusalOf(HEAD), VersionSnapshotException.Code.NOT_SNAPSHOT_SET);

    assertEquals(deleted, List.of());
  }

  /** Another pod deleted the snapshot, and its URN has since been given to a live entity. */
  @Test
  public void aStaleMarkerCacheDoesNotDeleteALiveEntity() {
    marked.remove(SNAPSHOT_ONE);
    storeAssertion(LIVE_ASSERTION, SNAPSHOT_TWO);
    VersionSnapshotMarkers.remember(SNAPSHOT_ONE, HEAD);
    VersionSnapshotMarkers.remember(LIVE_ASSERTION, HEAD);
    try {
      deleter.delete(caller, SET, false, HEAD);
    } finally {
      VersionSnapshotMarkers.forget(SNAPSHOT_ONE);
      VersionSnapshotMarkers.forget(LIVE_ASSERTION);
    }

    assertEquals(stored.keySet(), Set.of(HEAD, SNAPSHOT_ONE, COLUMN_COPY, LIVE_ASSERTION));
  }

  @Test
  public void aHeadThatIsAlreadyGoneDoesNotStopTheDelete() {
    stored.remove(HEAD);

    final VersionSetDeleteResult result = deleter.delete(caller, SET, true, null);

    assertEquals(stored.keySet(), Set.of());
    assertEquals(result.headUrn(), HEAD);
    assertFalse(result.headDeleted());
  }

  @Test
  public void aSetCreatedAgainDuringTheDeleteIsLeftAlone() {
    beforeSetDelete =
        () -> {
          storeMember(HEAD, SET);
          storeSnapshot(SNAPSHOT_ONE, SET);
          setVersion++;
          setCreatedOn++;
        };

    deleter.delete(caller, SET, false, HEAD);

    assertEquals(stored.keySet(), Set.of(SET, HEAD, SNAPSHOT_ONE));
  }

  @Test
  public void aSetWithoutALatestIsDeleted() {
    ((VersionSetProperties) stored.get(SET).get(VERSION_SET_PROPERTIES_ASPECT_NAME)).removeLatest();

    deleter.delete(caller, SET, false, HEAD);

    assertEquals(stored.keySet(), Set.of(HEAD));
  }

  /** The latest snapshot's label is free again once it is deleted, and the set still names it. */
  @Test
  public void aLatestSnapshotCreatedAgainWhileTheSetIsDeletedGoesToo() {
    beforeSetDelete =
        () -> {
          storeMember(HEAD, SET);
          storeSnapshot(SNAPSHOT_TWO, SET);
        };

    final VersionSetDeleteResult result = deleter.delete(caller, SET, false, HEAD);

    assertEquals(stored.keySet(), Set.of(HEAD));
    assertNull(aspect(HEAD, VERSION_PROPERTIES_ASPECT_NAME));
    assertEquals(result.deletedSnapshots().size(), 2);
  }

  @Test
  public void aHeadThatWasNotAuthorizedIsNotTouched() {
    // Gone when the caller was checked, and back since; or not the HEAD that was checked.
    for (Urn authorized : Arrays.asList(null, dataset("cascade.customers"))) {
      assertEquals(refusalOf(authorized), VersionSnapshotException.Code.HEAD_MODIFIED);
    }

    assertEquals(deleted, List.of());
  }

  @Test
  public void aHeadThatComesBackDuringTheDeleteIsNotDeleted() {
    stored.remove(HEAD);
    beforeSetDelete =
        () -> {
          storeMember(HEAD, SET);
          setVersion++;
        };

    assertThrows(VersionSnapshotException.class, () -> deleter.delete(caller, SET, true, null));

    assertTrue(stored.containsKey(HEAD));
    assertNotNull(aspect(HEAD, VERSION_PROPERTIES_ASPECT_NAME));
  }

  @Test
  public void aHeadThatMayNotBeDeletedLeavesTheSnapshots() {
    doThrow(new IllegalArgumentException("refused"))
        .when(hardDeleteService)
        .validateDelete(any(), any());

    expectThrows(IllegalArgumentException.class, () -> deleter.delete(caller, SET, true, HEAD));

    assertEquals(deleted, List.of());
  }

  private VersionSnapshotException.Code refusalOf(Urn authorizedHead) {
    return expectThrows(
            VersionSnapshotException.class,
            () -> deleter.delete(caller, SET, false, authorizedHead))
        .getCode();
  }

  @Test
  public void aMissingSetIsNotFound() {
    stored.remove(SET);

    assertEquals(refusalOf(HEAD), VersionSnapshotException.Code.NOT_FOUND);
    assertEquals(deleted, List.of());
  }
}
