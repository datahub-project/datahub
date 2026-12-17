package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.context.OperationFingerprint;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.EntityServiceAspectRetriever;
import com.linkedin.metadata.entity.TestEntityRegistry;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.BatchResolveItem;
import com.linkedin.metadata.entity.versioning.BatchResolveResult;
import com.linkedin.metadata.entity.versioning.EntityVersioningServiceImpl;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException.Code;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRequest;
import com.linkedin.metadata.entity.versioning.VersionSnapshotResult;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.models.registry.MergedEntityRegistry;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.SearchServiceSearchRetriever;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PropertyValue;
import com.linkedin.structured.PropertyValueArray;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Drives the snapshot engine against an in-memory view of storage: stored aspects are plain maps,
 * and the batch handed to the entity service is captured and inspected.
 */
public class VersionSnapshotManagerTest {

  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.orders,PROD)");
  private static final Urn SET = VersionSnapshotSupport.versionSetUrnFor(HEAD);
  private static final long NOW = 1_700_000_000_000L;
  private static final VersioningScheme SERVER = VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB;
  private static final VersioningScheme CALLER = VersioningScheme.LEXICOGRAPHIC_STRING;
  private static final VersionSnapshotLimits DEFAULT_LIMITS =
      new VersionSnapshotLimits(5000, 50000, 200000, 5000, false);

  private final Map<Urn, Map<String, Aspect>> stored = new HashMap<>();
  private final Set<Urn> existing = new HashSet<>();
  private final Set<Urn> markedSnapshots = new HashSet<>();
  private final Map<Urn, Map<String, SystemMetadata>> storedMetadata = new HashMap<>();
  private final Map<Urn, EntityResponse> entityResponses = new HashMap<>();

  private EntityService<?> entityService;
  private EntityServiceAspectRetriever aspectRetriever;
  private SearchServiceSearchRetriever searchRetriever;
  private SearchService searchService;
  private OperationContext systemContext;
  private OperationContext userContext;
  private EntityRegistry registry;
  private VersionSnapshotRules snapshotRules;
  private VersionSnapshotManager manager;
  private EntityVersioningServiceImpl service;
  private ArgumentCaptor<AspectsBatch> batchCaptor;

  @BeforeMethod
  @SuppressWarnings("unchecked")
  public void setup() throws Exception, EntityRegistryException {
    stored.clear();
    existing.clear();
    markedSnapshots.clear();
    storedMetadata.clear();
    entityResponses.clear();
    registry =
        new MergedEntityRegistry(new TestEntityRegistry())
            .apply(
                new ConfigEntityRegistry(
                    Snapshot.class.getClassLoader().getResourceAsStream("entity-registry.yml")));
    entityService = mock(EntityService.class);
    aspectRetriever = mock(EntityServiceAspectRetriever.class);
    searchService = mock(SearchService.class);
    searchRetriever = mock(SearchServiceSearchRetriever.class);
    when(searchRetriever.getSearchService()).thenReturn(searchService);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    when(aspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenAnswer(
            inv -> {
              final Map<Urn, Boolean> result = new HashMap<>();
              ((Set<Urn>) inv.getArgument(1)).forEach(u -> result.put(u, existing.contains(u)));
              return result;
            });
    when(aspectRetriever.getLatestAspectObject(
            any(OperationFingerprint.class), any(Urn.class), any(String.class)))
        .thenAnswer(
            inv ->
                stored
                    .getOrDefault(inv.<Urn>getArgument(1), Map.of())
                    .get(inv.<String>getArgument(2)));
    when(aspectRetriever.getLatestSystemAspects(any(OperationFingerprint.class), any()))
        .thenAnswer(inv -> systemAspects(inv.getArgument(1)));
    when(aspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), anySet(), anySet()))
        .thenAnswer(
            inv -> {
              final Map<Urn, Map<String, Aspect>> result = new HashMap<>();
              for (Urn urn : (Set<Urn>) inv.getArgument(1)) {
                final Map<String, Aspect> aspects = new HashMap<>();
                for (String name : (Set<String>) inv.getArgument(2)) {
                  final Aspect aspect = stored.getOrDefault(urn, Map.of()).get(name);
                  if (aspect != null) {
                    aspects.put(name, aspect);
                  }
                }
                result.put(urn, aspects);
              }
              return result;
            });

    final Authentication systemAuth =
        new Authentication(new Actor(ActorType.USER, "__datahub_system"), "");
    systemContext =
        TestOperationContexts.systemContext(
            null,
            () -> systemAuth,
            null,
            () -> registry,
            () ->
                RetrieverContext.builder()
                    .aspectRetriever(aspectRetriever)
                    .graphRetriever(GraphRetriever.EMPTY)
                    .searchRetriever(searchRetriever)
                    .cachingAspectRetriever(mock(CachingAspectRetriever.class))
                    .build(),
            null,
            opContext -> aspectRetriever.setSystemOperationContext(opContext),
            null);
    userContext =
        systemContext.toBuilder()
            .requestContext(RequestContext.TEST.build())
            .build(systemContext.getSessionActorContext(), false);

    snapshotRules = mock(VersionSnapshotRules.class);
    when(snapshotRules.rule("dataset"))
        .thenReturn(
            Optional.of(
                new SnapshotRule(
                    "name",
                    Set.of("forms", "versionProperties", "status"),
                    Set.of("status", "snapshotProperties"),
                    Set.of("status"),
                    Set.of())));
    when(snapshotRules.rule(argThat(type -> !"dataset".equals(type)))).thenReturn(Optional.empty());

    batchCaptor = ArgumentCaptor.forClass(AspectsBatch.class);
    when(entityService.ingestProposal(
            any(OperationContext.class), batchCaptor.capture(), anyBoolean()))
        .thenReturn(List.of());
    when(entityService.getEntityV2(
            any(OperationContext.class), any(String.class), any(Urn.class), anySet(), anyBoolean()))
        .thenAnswer(inv -> entityResponses.get(inv.<Urn>getArgument(2)));
    when(entityService.getEntitiesV2(
            any(OperationContext.class), any(String.class), anySet(), anySet(), anyBoolean()))
        .thenAnswer(
            inv -> {
              final Map<Urn, EntityResponse> result = new HashMap<>();
              ((Set<Urn>) inv.getArgument(2))
                  .forEach(
                      u -> {
                        if (entityResponses.containsKey(u)) {
                          result.put(u, entityResponses.get(u));
                        }
                      });
              return result;
            });

    manager =
        new VersionSnapshotManager(entityService, systemContext, snapshotRules, DEFAULT_LIMITS);
    service =
        new EntityVersioningServiceImpl(
            entityService, systemContext, snapshotRules, DEFAULT_LIMITS, true);

    existing.add(HEAD);
    stored.put(HEAD, new HashMap<>());
    entityResponses.put(HEAD, response(HEAD, "dataset", Map.of()));
  }

  // ---- fixtures ----

  /** Like EntityServiceAspectRetriever, answers only URNs of the first URN's entity type. */
  private Map<Urn, Map<String, SystemAspect>> systemAspects(Map<Urn, Set<String>> request) {
    final Map<Urn, Map<String, SystemAspect>> result = new HashMap<>();
    final String requestType =
        request.keySet().stream().findFirst().map(Urn::getEntityType).orElse(null);
    request.forEach(
        (urn, names) -> {
          if (!urn.getEntityType().equals(requestType)) {
            return;
          }
          final Map<String, SystemAspect> aspects = new HashMap<>();
          if (existing.contains(urn)) {
            final String keyAspect = registry.getEntitySpec(urn.getEntityType()).getKeyAspectName();
            final SystemMetadata metadata = new SystemMetadata();
            if (markedSnapshots.contains(urn)) {
              VersionSnapshotMarker.mark(metadata, urn);
            }
            aspects.put(keyAspect, systemAspect(new Aspect(new DataMap()), metadata));
          }
          for (String name : names) {
            final Aspect aspect = stored.getOrDefault(urn, Map.of()).get(name);
            if (aspect != null) {
              aspects.put(
                  name,
                  systemAspect(
                      aspect,
                      storedMetadata
                          .getOrDefault(urn, Map.of())
                          .getOrDefault(name, new SystemMetadata())));
            }
          }
          result.put(urn, aspects);
        });
    return result;
  }

  private static SystemAspect systemAspect(Aspect aspect, SystemMetadata metadata) {
    final SystemAspect systemAspect = mock(SystemAspect.class);
    when(systemAspect.getRecordTemplate()).thenReturn(aspect);
    when(systemAspect.getSystemMetadata()).thenReturn(metadata);
    return systemAspect;
  }

  private static EntityResponse response(Urn urn, String type, Map<String, DataMap> aspects) {
    final EnvelopedAspectMap map = new EnvelopedAspectMap();
    aspects.forEach(
        (name, data) ->
            map.put(
                name,
                new EnvelopedAspect()
                    .setName(name)
                    .setValue(new Aspect(data))
                    .setCreated(
                        new AuditStamp()
                            .setTime(NOW)
                            .setActor(UrnUtils.getUrn("urn:li:corpuser:a")))));
    return new EntityResponse().setUrn(urn).setEntityName(type).setAspects(map);
  }

  private static DataMap schemaMetadata(String... fieldPaths) {
    final DataMap data = new DataMap();
    data.put("schemaName", "orders");
    data.put("platform", "urn:li:dataPlatform:hive");
    data.put("version", 0L);
    data.put("hash", "");
    final DataMap other = new DataMap();
    other.put("rawSchema", "");
    final DataMap platformSchema = new DataMap();
    platformSchema.put("com.linkedin.schema.OtherSchema", other);
    data.put("platformSchema", platformSchema);
    final DataList fields = new DataList();
    for (String path : fieldPaths) {
      final DataMap field = new DataMap();
      field.put("fieldPath", path);
      field.put("nativeDataType", "string");
      final DataMap type = new DataMap();
      type.put("com.linkedin.schema.StringType", new DataMap());
      final DataMap typeWrapper = new DataMap();
      typeWrapper.put("type", type);
      field.put("type", typeWrapper);
      fields.add(field);
    }
    data.put("fields", fields);
    return data;
  }

  private static Aspect versionProperties(
      String label, String sortId, boolean snapshot, VersioningScheme scheme) {
    return new Aspect(
        new VersionProperties()
            .setVersionSet(SET)
            .setVersion(new VersionTag().setVersionTag(label))
            .setSortId(sortId)
            .setVersioningScheme(scheme)
            .setIsSnapshot(snapshot)
            .data());
  }

  /** HEAD is labelled and its set exists; {@code lastServerLabel} may be null. */
  private void headInSet(Urn latest, Long lastServerLabel, VersioningScheme scheme) {
    stored
        .computeIfAbsent(HEAD, k -> new HashMap<>())
        .put(
            VERSION_PROPERTIES_ASPECT_NAME,
            versionProperties("HEAD", scheme == CALLER ? "0" : "AAAAAAAA", false, scheme));
    final VersionSetProperties set =
        new VersionSetProperties()
            .setVersioningScheme(scheme)
            .setLatest(latest)
            .setHead(HEAD)
            .setUrnKeyField("name");
    if (lastServerLabel != null) {
      set.setLastServerLabel(lastServerLabel);
    }
    stored
        .computeIfAbsent(SET, k -> new HashMap<>())
        .put(VERSION_SET_PROPERTIES_ASPECT_NAME, new Aspect(set.data()));
    existing.add(SET);
  }

  private Urn snapshotUrn(String label) {
    return VersionSnapshotSupport.snapshotUrnFor(
        HEAD, registry.getEntitySpec("dataset"), "name", label);
  }

  private Urn addSnapshot(String label, String sortId, VersioningScheme scheme) {
    final Urn urn = snapshotUrn(label);
    existing.add(urn);
    markedSnapshots.add(urn);
    stored
        .computeIfAbsent(urn, k -> new HashMap<>())
        .put(VERSION_PROPERTIES_ASPECT_NAME, versionProperties(label, sortId, true, scheme));
    return urn;
  }

  /** A regular (non-snapshot) member of the set. */
  private Urn addRegular(String name, String sortId) {
    final Urn urn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db." + name + ",PROD)");
    existing.add(urn);
    stored
        .computeIfAbsent(urn, k -> new HashMap<>())
        .put(VERSION_PROPERTIES_ASPECT_NAME, versionProperties(name, sortId, false, SERVER));
    return urn;
  }

  /** What a walk of the set's members in the index returns, in this order. */
  private void indexed(Urn... members) {
    final SearchEntityArray hits = new SearchEntityArray();
    for (Urn member : members) {
      hits.add(new SearchEntity().setEntity(member));
    }
    when(searchRetriever.scroll(any(), any(), any(), anyInt(), any(), any()))
        .thenReturn(new ScrollResult().setEntities(hits));
  }

  private static VersionSnapshotLimits limits(
      int columns, int aspects, int concurrentAspectWrites, long queueTimeoutMillis) {
    return new VersionSnapshotLimits(
        columns, aspects, concurrentAspectWrites, queueTimeoutMillis, false);
  }

  private VersionSnapshotResult create(VersionSnapshotRequest request) {
    return manager.createVersionSnapshot(userContext, HEAD, request);
  }

  private static VersionSnapshotRequest server(String expectedLatest) {
    return VersionSnapshotRequest.builder().expectedLatest(expectedLatest).build();
  }

  private static VersionSnapshotRequest caller(String label, String sortId) {
    return VersionSnapshotRequest.builder().label(label).sortId(sortId).build();
  }

  private static Code codeOf(Runnable action) {
    return expectThrows(VersionSnapshotException.class, action::run).getCode();
  }

  private void assertNothingWritten() {
    verify(entityService, never())
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), anyBoolean());
  }

  /** The sortId the create wrote for {@code snapshot}. */
  private String writtenSortId(Urn snapshot) {
    final MCPItem write =
        batchCaptor.getValue().getMCPItems().stream()
            .filter(
                i ->
                    i.getUrn().equals(snapshot)
                        && i.getAspectName().equals(VERSION_PROPERTIES_ASPECT_NAME))
            .findFirst()
            .orElseThrow();
    return new VersionProperties(write.getRecordTemplate().data()).getSortId();
  }

  private void softDelete(Urn urn) {
    stored
        .computeIfAbsent(urn, k -> new HashMap<>())
        .put(STATUS_ASPECT_NAME, new Aspect(new Status().setRemoved(true).data()));
  }

  // ---- create: labels ----

  @Test
  public void testFirstServerLabelCreatesSetAndLabelsHead() {
    final VersionSnapshotResult result = create(server("HEAD"));

    assertEquals(result.label(), "1");
    assertEquals(result.versionSetUrn(), SET);
    assertFalse(result.alreadyExisted());
    assertEquals(result.snapshotUrn(), snapshotUrn("1"));

    final List<? extends MCPItem> items = batchCaptor.getValue().getMCPItems();
    final MCPItem headWrite =
        items.stream()
            .filter(
                i ->
                    i.getUrn().equals(HEAD)
                        && i.getAspectName().equals(VERSION_PROPERTIES_ASPECT_NAME))
            .findFirst()
            .orElseThrow();
    assertEquals(headWrite.getChangeType(), ChangeType.UPSERT);
    assertEquals(
        new VersionProperties(headWrite.getRecordTemplate().data()).getVersion().getVersionTag(),
        "HEAD");
    assertFalse(VersionSnapshotMarker.hasMarker(headWrite.getSystemMetadata()));
    // The side effects create the set from the snapshot's own item, so it must name HEAD.
    final MCPItem snapshotWrite =
        items.stream()
            .filter(
                i ->
                    i.getUrn().equals(snapshotUrn("1"))
                        && i.getAspectName().equals(VERSION_PROPERTIES_ASPECT_NAME))
            .findFirst()
            .orElseThrow();
    assertEquals(VersionSnapshotMarker.headOf(snapshotWrite.getSystemMetadata()), HEAD);
    // The first server snapshot sorts right above HEAD.
    assertEquals(
        new VersionProperties(snapshotWrite.getRecordTemplate().data()).getSortId(), "AAAAAAAB");
    assertEquals(
        new VersionProperties(headWrite.getRecordTemplate().data()).getSortId(), "AAAAAAAA");
    // Every row of the snapshot carries the marker.
    items.stream()
        .filter(i -> i.getUrn().equals(result.snapshotUrn()))
        .forEach(
            i ->
                assertTrue(
                    VersionSnapshotMarker.hasMarker(i.getSystemMetadata()), i.getAspectName()));
  }

  @Test
  public void testServerLabelNeverReusesCounterOrTakenUrn() {
    final Urn latest = addSnapshot("3", "AAAAAAAC", SERVER);
    // Snapshots 4 and 5 were created and hard-deleted; the counter remembers them. 6 is squatted.
    headInSet(latest, 5L, SERVER);
    existing.add(snapshotUrn("6"));

    assertEquals(create(server("3")).label(), "7");
    // The sortId moves with the label, past the skipped ones.
    assertEquals(writtenSortId(snapshotUrn("7")), "AAAAAAAH");
  }

  @Test
  public void testServerSortIdSortsAboveSoftDeletedTopSnapshot() {
    final Urn eight = addSnapshot("8", "AAAAAAAI", SERVER);
    softDelete(addSnapshot("9", "AAAAAAAJ", SERVER));
    headInSet(eight, 9L, SERVER);

    assertEquals(create(server("8")).label(), "10");
    // Above the soft-deleted ~9, so restoring ~9 can't shadow the new snapshot.
    assertEquals(writtenSortId(snapshotUrn("10")), "AAAAAAAK");
  }

  @Test
  public void testServerSortIdWhenLatestIsHeadAfterAllSnapshotsHidden() {
    softDelete(addSnapshot("1", "AAAAAAAB", SERVER));
    softDelete(addSnapshot("2", "AAAAAAAC", SERVER));
    headInSet(HEAD, 2L, SERVER);

    assertEquals(create(server("HEAD")).label(), "3");
    assertEquals(writtenSortId(snapshotUrn("3")), "AAAAAAAD");
  }

  @Test
  public void testServerSortIdWhenLatestSnapshotHardDeleted() {
    addSnapshot("2", "AAAAAAAC", SERVER);
    // ~3 was hard-deleted; the set still names it.
    headInSet(snapshotUrn("3"), 3L, SERVER);

    assertEquals(create(server(null)).label(), "4");
    assertEquals(writtenSortId(snapshotUrn("4")), "AAAAAAAE");
  }

  @Test
  public void testServerSortIdSortsAboveSoftDeletedSnapshotAboveRegularLatest() {
    // Mixed set: ~2 took one above the regular latest, then was soft-deleted.
    final Urn one = addSnapshot("1", "AAAAAAAB", SERVER);
    final Urn regular = addRegular("regular", "AAAAAAAZ");
    final Urn two = addSnapshot("2", "AAAAAABA", SERVER);
    softDelete(two);
    headInSet(regular, 2L, SERVER);
    indexed(two, regular, one, HEAD);

    assertEquals(create(server(null)).label(), "3");
    // Not ~3's label id (AAAAAAAD) or one above the latest (AAAAAABA, ~2's): restoring ~2 must not
    // tie with it.
    assertEquals(writtenSortId(snapshotUrn("3")), "AAAAAABB");
  }

  @Test
  public void testServerSortIdSortsAboveSoftDeletedRegularMember() {
    final Urn one = addSnapshot("1", "AAAAAAAB", SERVER);
    final Urn regular = addRegular("regular", "AAAAAAAZ");
    softDelete(regular);
    headInSet(one, 1L, SERVER);
    indexed(regular, one, HEAD);

    assertEquals(create(server("1")).label(), "2");
    // Restoring the regular version must not put it back above the new snapshot.
    assertEquals(writtenSortId(snapshotUrn("2")), "AAAAAABA");
  }

  @Test
  public void testServerSnapshotRefusedWhenLatestSortIdIsNotGenerated() {
    // An ingested regular version whose sortId no generated id can sort above.
    final Urn regular = addRegular("regular", "beta");
    headInSet(regular, null, SERVER);
    indexed(regular, HEAD);

    assertEquals(codeOf(() -> create(server(null))), Code.SORT_ID_NOT_ABOVE_LATEST);
    assertNothingWritten();
  }

  @Test
  public void testServerLabelPastTheLargestSortIdIsRefused() {
    final Urn top = addSnapshot("208827064575", "ZZZZZZZZ", SERVER);
    headInSet(top, 208_827_064_575L, SERVER);

    assertEquals(codeOf(() -> create(server(null))), Code.LABEL_EXISTS);
    assertNothingWritten();
  }

  @Test
  public void testCallerLabelRetryReturnsExistingSnapshot() {
    final Urn snapshot = addSnapshot("1.0", "100", CALLER);
    headInSet(snapshot, null, CALLER);

    final VersionSnapshotResult result = create(caller("1.0", "100"));

    assertTrue(result.alreadyExisted());
    assertEquals(result.snapshotUrn(), snapshot);
    assertNothingWritten();
  }

  @Test
  public void testCallerLabelWithDifferentSortIdIsLabelExists() {
    final Urn snapshot = addSnapshot("1.0", "100", CALLER);
    headInSet(snapshot, null, CALLER);

    assertEquals(codeOf(() -> create(caller("1.0", "200"))), Code.LABEL_EXISTS);
  }

  @Test
  public void testCallerLabelRules() {
    final Urn snapshot = addSnapshot("1.0", "100", CALLER);
    headInSet(snapshot, null, CALLER);

    assertEquals(codeOf(() -> create(caller("2.0", "100"))), Code.SORT_ID_NOT_ABOVE_LATEST);
    assertEquals(codeOf(() -> create(caller("HEAD", "200"))), Code.RESERVED_LABEL);
    assertEquals(codeOf(() -> create(caller("latest", "200"))), Code.RESERVED_LABEL);
    assertEquals(codeOf(() -> create(caller("2.0", "bad sort id"))), Code.INVALID_SORT_ID);
    assertEquals(codeOf(() -> create(caller("a_b", "200"))), Code.INVALID_LABEL);
    assertEquals(codeOf(() -> create(caller("2.0", null))), Code.INVALID_LABEL);
    assertEquals(codeOf(() -> create(server("1.0"))), Code.LABEL_MODE_MISMATCH);
    assertNothingWritten();
  }

  @Test
  public void testHeadWhoseSetRowIsGoneIsNotRetryable() {
    final Urn latest = addSnapshot("1", "AAAAAAAB", SERVER);
    headInSet(latest, 1L, SERVER);
    stored.remove(SET);
    existing.remove(SET);

    final VersionSnapshotException e =
        expectThrows(VersionSnapshotException.class, () -> create(server("1")));

    assertEquals(e.getCode(), Code.HEAD_REMOVED);
    assertFalse(e.isRetryable());
    assertNothingWritten();
  }

  @Test
  public void testExpectedLatestHeadMatchesInAnyCase() {
    assertEquals(create(server("head")).label(), "1");
  }

  @Test
  public void testServerSetRejectsSuppliedLabelButNotAMissingExpectedLatest() {
    final Urn latest = addSnapshot("1", "AAAAAAAB", SERVER);
    headInSet(latest, 1L, SERVER);

    assertEquals(codeOf(() -> create(caller("2.0", "200"))), Code.LABEL_MODE_MISMATCH);
    assertEquals(create(server(null)).label(), "2");
  }

  @Test
  public void testVersionLabelledHeadInASetWithoutHeadIsAnOrdinaryVersion() {
    // Labels are free text in sets without snapshots, so the label alone doesn't make HEAD.
    headInSet(HEAD, null, SERVER);
    stored
        .get(SET)
        .put(
            VERSION_SET_PROPERTIES_ASPECT_NAME,
            new Aspect(
                new VersionSetProperties().setVersioningScheme(SERVER).setLatest(HEAD).data()));

    assertEquals(codeOf(() -> create(server(null))), Code.NOT_SNAPSHOTTABLE);
    assertNull(manager.resolveVersion(userContext, HEAD, "HEAD").entityUrn());
    when(searchService.scrollAcrossEntities(
            any(OperationContext.class), anyList(), any(), any(), anyList(), any(), any(), any()))
        .thenReturn(
            new ScrollResult()
                .setEntities(new SearchEntityArray(List.of(new SearchEntity().setEntity(HEAD)))));
    assertTrue(service.listCurrentVersions(userContext, "dataset", 10, null).results().isEmpty());
    assertNothingWritten();
  }

  @Test
  public void testStaleExpectedLatestFailsBeforeWriting() {
    final Urn latest = addSnapshot("2", "AAAAAAAC", SERVER);
    headInSet(latest, 2L, SERVER);

    assertEquals(codeOf(() -> create(server("1"))), Code.STALE_LATEST);
    assertNothingWritten();
  }

  @Test
  public void testSetStartedAfterTheCreateWasAuthorizedIsRefused() {
    // The API saw no set; a concurrent first snapshot started one before this create read HEAD.
    final Urn latest = addSnapshot("1", "AAAAAAAB", SERVER);
    headInSet(latest, 1L, SERVER);

    final VersionSnapshotException e =
        expectThrows(VersionSnapshotException.class, () -> create(authorizedOn(null)));

    assertEquals(e.getCode(), Code.HEAD_MODIFIED);
    assertTrue(e.isRetryable());
    assertNothingWritten();
    assertEquals(create(authorizedOn(SET)).label(), "2");
  }

  private static VersionSnapshotRequest authorizedOn(Urn set) {
    return VersionSnapshotRequest.builder()
        .expectedLatest("1")
        .authorizedVersionSet(new VersionSnapshotRequest.AuthorizedVersionSet(set))
        .build();
  }

  @Test
  public void testUrnTooLong() {
    final Urn longHead =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + "t".repeat(600) + ",PROD)");
    existing.add(longHead);
    entityResponses.put(longHead, response(longHead, "dataset", Map.of()));

    assertEquals(
        codeOf(() -> manager.createVersionSnapshot(userContext, longHead, server("HEAD"))),
        Code.URN_TOO_LONG);
  }

  // ---- create: what is copied ----

  @Test
  public void testDenyListIsNotRequestedFromHead() throws Exception {
    create(server("HEAD"));

    @SuppressWarnings("unchecked")
    final ArgumentCaptor<Set<String>> requested = ArgumentCaptor.forClass(Set.class);
    verify(entityService)
        .getEntityV2(
            any(OperationContext.class), eq("dataset"), eq(HEAD), requested.capture(), eq(false));
    final Set<String> names = requested.getValue();
    assertFalse(names.contains("forms"), "policy deny list");
    assertFalse(names.contains(VERSION_PROPERTIES_ASPECT_NAME), "implicit exclusion");
    assertFalse(names.contains("status"), "implicit exclusion");
    assertFalse(names.contains("datasetProfile"), "timeseries");
    assertTrue(names.contains("schemaMetadata"));
  }

  @Test
  public void testSourceCreatedTimestampIncludesColumnEdits() {
    final Urn column = UrnUtils.getUrn("urn:li:schemaField:(" + HEAD + ",id)");
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata("id"))));
    final DataMap documentation = new DataMap();
    documentation.put("documentations", new DataList());
    final EntityResponse columnResponse =
        response(column, "schemaField", Map.of("documentation", documentation));
    columnResponse.getAspects().get("documentation").getCreated().setTime(NOW + 1000);
    entityResponses.put(column, columnResponse);
    existing.add(column);

    final VersionSnapshotResult result = create(server("HEAD"));

    final MCPItem snapshotProperties =
        batchCaptor.getValue().getMCPItems().stream()
            .filter(
                i ->
                    i.getUrn().equals(result.snapshotUrn())
                        && i.getAspectName().equals(VERSION_PROPERTIES_ASPECT_NAME))
            .findFirst()
            .orElseThrow();
    assertEquals(
        new VersionProperties(snapshotProperties.getRecordTemplate().data())
            .getSourceCreatedTimestamp()
            .getTime(),
        NOW + 1000);
  }

  @Test
  public void testOnlyColumnsWithCopyableAspectsAreCopied() {
    final Urn withEntity = UrnUtils.getUrn("urn:li:schemaField:(" + HEAD + ",id)");
    // A schemaField row with only status (written by older versions) has nothing to copy.
    final Urn statusOnly = UrnUtils.getUrn("urn:li:schemaField:(" + HEAD + ",note)");
    final DataMap status = new DataMap();
    status.put("removed", false);
    entityResponses.put(statusOnly, response(statusOnly, "schemaField", Map.of("status", status)));
    existing.add(statusOnly);
    entityResponses.put(
        HEAD,
        response(
            HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata("id", "amount", "note"))));
    final DataMap documentation = new DataMap();
    documentation.put("documentations", new DataList());
    entityResponses.put(
        withEntity, response(withEntity, "schemaField", Map.of("documentation", documentation)));
    existing.add(withEntity);

    final VersionSnapshotResult result = create(server("HEAD"));

    final Map<Urn, Set<String>> columnAspects =
        batchCaptor.getValue().getMCPItems().stream()
            .filter(i -> i.getUrn().getEntityType().equals("schemaField"))
            .collect(
                Collectors.groupingBy(
                    MCPItem::getUrn,
                    Collectors.mapping(MCPItem::getAspectName, Collectors.toSet())));
    final Urn copyOfId = UrnUtils.getUrn("urn:li:schemaField:(" + result.snapshotUrn() + ",id)");
    assertEquals(columnAspects.keySet(), Set.of(copyOfId));
    columnAspects.forEach(
        (urn, aspects) -> {
          assertEquals(urn.getEntityKey().get(0), result.snapshotUrn().toString());
          assertTrue(aspects.contains("snapshotProperties"), urn.toString());
          assertFalse(aspects.contains("status") || aspects.contains("forms"), urn.toString());
        });
    assertTrue(columnAspects.get(copyOfId).contains("documentation"));
  }

  @Test
  public void testColumnUrnsEncodeTheFieldPath() {
    final String fieldPath = "address(street,city)";
    final Urn liveColumn = SchemaFieldUtils.generateSchemaFieldUrn(HEAD, fieldPath);
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata(fieldPath, "id"))));
    final DataMap documentation = new DataMap();
    documentation.put("documentations", new DataList());
    entityResponses.put(
        liveColumn, response(liveColumn, "schemaField", Map.of("documentation", documentation)));
    existing.add(liveColumn);

    final VersionSnapshotResult result = create(server("HEAD"));

    final Map<Urn, Set<String>> columnAspects =
        batchCaptor.getValue().getMCPItems().stream()
            .filter(i -> i.getUrn().getEntityType().equals("schemaField"))
            .collect(
                Collectors.groupingBy(
                    MCPItem::getUrn,
                    Collectors.mapping(MCPItem::getAspectName, Collectors.toSet())));
    final Urn copy = SchemaFieldUtils.generateSchemaFieldUrn(result.snapshotUrn(), fieldPath);
    assertEquals(columnAspects.keySet(), Set.of(copy));
    assertTrue(columnAspects.get(copy).contains("documentation"));
  }

  @Test
  public void testSnapshotWithTooManyColumnsIsRefused() {
    final VersionSnapshotManager small =
        new VersionSnapshotManager(
            entityService, systemContext, snapshotRules, limits(2, 50000, 200000, 5000));
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata("a", "b", "c"))));
    documentedColumn("a");
    documentedColumn("b");
    documentedColumn("c");

    assertEquals(
        codeOf(() -> small.createVersionSnapshot(userContext, HEAD, server("HEAD"))),
        Code.SNAPSHOT_TOO_LARGE);
    assertNothingWritten();
  }

  @Test
  public void testSnapshotAboveTheRowCapIsRefused() {
    // One aspect on HEAD, but HEAD's versionProperties, the key and the snapshot's
    // versionProperties make four rows. The columns have no entities, so they add none.
    final VersionSnapshotManager small =
        new VersionSnapshotManager(
            entityService, systemContext, snapshotRules, limits(5000, 3, 200000, 5000));
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata("a", "b", "c"))));

    assertEquals(
        codeOf(() -> small.createVersionSnapshot(userContext, HEAD, server("HEAD"))),
        Code.SNAPSHOT_TOO_LARGE);
    assertNothingWritten();
  }

  @Test
  public void testHeadModifiedAfterIfUnmodifiedSinceIsRefused() {
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata("id"))));

    assertEquals(
        codeOf(
            () ->
                create(
                    VersionSnapshotRequest.builder()
                        .expectedLatest("HEAD")
                        .ifUnmodifiedSince(NOW - 1)
                        .build())),
        Code.HEAD_MODIFIED);
    assertNothingWritten();
    assertEquals(
        create(
                VersionSnapshotRequest.builder()
                    .expectedLatest("HEAD")
                    .ifUnmodifiedSince(NOW)
                    .build())
            .label(),
        "1");
  }

  // ---- create: concurrency and failures ----

  /** The write fails after another create got there: the snapshot URN now exists. */
  private void failIngestAfterSnapshotAppears(Urn snapshot, String label, String sortId) {
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenAnswer(
            inv -> {
              existing.add(snapshot);
              stored.put(
                  snapshot,
                  new HashMap<>(
                      Map.of(
                          VERSION_PROPERTIES_ASPECT_NAME,
                          versionProperties(
                              label, sortId, true, label.equals("1") ? SERVER : CALLER))));
              throw new IllegalStateException("duplicate key");
            });
  }

  @Test
  public void testLosingTheCreateOnlyKeyRaceInCallerModeReturnsTheWinner() {
    failIngestAfterSnapshotAppears(snapshotUrn("1.0"), "1.0", "100");

    final VersionSnapshotResult result = create(caller("1.0", "100"));

    assertTrue(result.alreadyExisted());
    assertEquals(result.snapshotUrn(), snapshotUrn("1.0"));
  }

  @Test
  public void testLosingTheCreateOnlyKeyRaceInServerModeIsStaleLatest() {
    failIngestAfterSnapshotAppears(snapshotUrn("1"), "1", "AAAAAAAB");

    assertEquals(codeOf(() -> create(server("HEAD"))), Code.STALE_LATEST);
  }

  @Test
  public void testWinnerWithTheSameActorAndTimeIsNotThisCall() {
    // Another create by the same user in the same millisecond wrote label 1 first: its stored
    // versionProperties matches this call in everything but the request id.
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenAnswer(
            inv -> {
              for (MCPItem item : inv.<AspectsBatch>getArgument(1).getMCPItems()) {
                if (VersionSnapshotMarker.hasMarker(item.getSystemMetadata())) {
                  existing.add(item.getUrn());
                  stored
                      .computeIfAbsent(item.getUrn(), k -> new HashMap<>())
                      .put(item.getAspectName(), new Aspect(item.getRecordTemplate().data()));
                  final SystemMetadata other =
                      VersionSnapshotMarker.mark(new SystemMetadata(), item.getUrn());
                  other.getProperties().put(VersionSnapshotCreator.REQUEST_ID_KEY, "another-call");
                  storedMetadata
                      .computeIfAbsent(item.getUrn(), k -> new HashMap<>())
                      .put(item.getAspectName(), other);
                }
              }
              throw new IllegalStateException("duplicate key");
            });

    assertEquals(codeOf(() -> create(server("HEAD"))), Code.STALE_LATEST);
  }

  @Test
  public void testFailureAfterTheCommitReturnsTheSnapshot() {
    // The batch commits, then a post-commit step (e.g. the MCL produce) throws.
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenAnswer(
            inv -> {
              for (MCPItem item : inv.<AspectsBatch>getArgument(1).getMCPItems()) {
                if (VersionSnapshotMarker.hasMarker(item.getSystemMetadata())) {
                  existing.add(item.getUrn());
                  stored
                      .computeIfAbsent(item.getUrn(), k -> new HashMap<>())
                      .put(item.getAspectName(), new Aspect(item.getRecordTemplate().data()));
                  storedMetadata
                      .computeIfAbsent(item.getUrn(), k -> new HashMap<>())
                      .put(item.getAspectName(), item.getSystemMetadata());
                }
              }
              throw new IllegalStateException("MCL produce failed");
            });

    final VersionSnapshotResult result = create(server("HEAD"));

    assertEquals(result.label(), "1");
    assertFalse(result.alreadyExisted());
  }

  @Test
  public void testFailedPreconditionOnTheSetRowIsStaleLatest() {
    final ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    final BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(SET);
    when(item.getAspectName()).thenReturn(VERSION_SET_PROPERTIES_ASPECT_NAME);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    collection.addException(
        AspectValidationException.forPrecondition(item, "version mismatch", null));
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenThrow(new ValidationException(collection));

    assertEquals(codeOf(() -> create(server("HEAD"))), Code.STALE_LATEST);
  }

  /** The rows one server-labelled create of {@code head} writes. */
  private int rowsOfOneCreate(Urn head) {
    manager.createVersionSnapshot(userContext, head, server("HEAD"));
    return batchCaptor.getValue().getMCPItems().size();
  }

  @Test
  public void testFailedCreateReleasesItsWritePermits() {
    final int rows = rowsOfOneCreate(HEAD);
    final VersionSnapshotManager exact =
        new VersionSnapshotManager(
            entityService, systemContext, snapshotRules, limits(5000, rows, rows, 50));
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenThrow(new IllegalStateException("storage down"))
        .thenReturn(List.of());

    expectThrows(
        IllegalStateException.class,
        () -> exact.createVersionSnapshot(userContext, HEAD, server("HEAD")));

    assertEquals(exact.createVersionSnapshot(userContext, HEAD, server("HEAD")).label(), "1");
  }

  /**
   * Runs {@code action} while a create of HEAD is inside its write, holding its write permits, on a
   * server that allows {@code concurrentAspectWrites} rows in flight.
   */
  private void whileHeadIsBeingCreated(int concurrentAspectWrites, ThrowingConsumer action)
      throws Exception {
    final VersionSnapshotManager limited =
        new VersionSnapshotManager(
            entityService,
            systemContext,
            snapshotRules,
            limits(5000, concurrentAspectWrites, concurrentAspectWrites, 50));
    final CountDownLatch inWrite = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenAnswer(
            inv -> {
              final boolean ofHead =
                  inv.<AspectsBatch>getArgument(1).getMCPItems().stream()
                      .anyMatch(i -> i.getUrn().equals(HEAD));
              if (ofHead) {
                inWrite.countDown();
                release.await(10, TimeUnit.SECONDS);
              }
              return List.of();
            });
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<VersionSnapshotResult> first =
          executor.submit(() -> limited.createVersionSnapshot(userContext, HEAD, server("HEAD")));
      assertTrue(inWrite.await(10, TimeUnit.SECONDS));
      action.accept(limited);
      release.countDown();
      assertEquals(first.get(10, TimeUnit.SECONDS).label(), "1");
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @FunctionalInterface
  private interface ThrowingConsumer {
    void accept(VersionSnapshotManager manager) throws Exception;
  }

  private Urn otherHead() {
    final Urn other = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.items,PROD)");
    existing.add(other);
    entityResponses.put(other, response(other, "dataset", Map.of()));
    return other;
  }

  @Test
  public void testCreateWaitingTooLongForWritePermitsIsRetryable() throws Exception {
    final Urn other = otherHead();
    final int rows = Math.max(rowsOfOneCreate(HEAD), rowsOfOneCreate(other));
    whileHeadIsBeingCreated(
        rows,
        limited -> {
          final VersionSnapshotException e =
              expectThrows(
                  VersionSnapshotException.class,
                  () -> limited.createVersionSnapshot(userContext, other, server("HEAD")));
          assertEquals(e.getCode(), Code.CREATE_LIMIT_REACHED);
          assertTrue(e.isRetryable());
        });
  }

  @Test
  public void testCreatesRunTogetherWhileTheirRowsFit() throws Exception {
    final Urn other = otherHead();
    final int rows = Math.max(rowsOfOneCreate(HEAD), rowsOfOneCreate(other));
    whileHeadIsBeingCreated(
        2 * rows,
        limited ->
            assertEquals(
                limited.createVersionSnapshot(userContext, other, server("HEAD")).label(), "1"));
  }

  @Test
  public void testWideSchemaReservesAnEstimateOfItsRows() throws Exception {
    final Urn other = otherHead();
    final String[] fields =
        IntStream.range(0, 150).mapToObj(i -> "col_" + i).toArray(String[]::new);
    entityResponses.put(
        other, response(other, "dataset", Map.of("schemaMetadata", schemaMetadata(fields))));
    // 150 named columns with no metadata: about 750 rows estimated, a handful written. Counting
    // every copyable column aspect would reserve the whole 1,000-row pod limit and time out.
    whileHeadIsBeingCreated(
        1000,
        limited ->
            assertEquals(
                limited.createVersionSnapshot(userContext, other, server("HEAD")).label(), "1"));
  }

  /** A live column of HEAD with a documentation aspect, so a snapshot copies it. */
  private Urn documentedColumn(String fieldPath) {
    final Urn column = SchemaFieldUtils.generateSchemaFieldUrn(HEAD, fieldPath);
    final DataMap documentation = new DataMap();
    documentation.put("documentations", new DataList());
    entityResponses.put(
        column, response(column, "schemaField", Map.of("documentation", documentation)));
    existing.add(column);
    return column;
  }

  /** The column URNs the create's batch writes, with the aspects of each. */
  private Map<Urn, Set<String>> writtenColumns() {
    return batchCaptor.getValue().getMCPItems().stream()
        .filter(i -> i.getUrn().getEntityType().equals("schemaField"))
        .collect(
            Collectors.groupingBy(
                MCPItem::getUrn, Collectors.mapping(MCPItem::getAspectName, Collectors.toSet())));
  }

  /** The aspect the create's batch writes on {@code urn}. */
  private DataMap written(Urn urn, String aspectName) {
    return batchCaptor.getValue().getMCPItems().stream()
        .filter(i -> i.getUrn().equals(urn) && i.getAspectName().equals(aspectName))
        .findFirst()
        .orElseThrow()
        .getRecordTemplate()
        .data();
  }

  /** The latest the create's versionProperties write asks the transaction to re-check, if any. */
  private String expectedLatestSent(Urn snapshot) {
    return batchCaptor.getValue().getMCPItems().stream()
        .filter(
            i ->
                i.getUrn().equals(snapshot)
                    && i.getAspectName().equals(VERSION_PROPERTIES_ASPECT_NAME))
        .findFirst()
        .orElseThrow()
        .getSystemMetadata()
        .getProperties()
        .get(VersionSnapshotMarker.EXPECTED_LATEST_KEY);
  }

  @Test
  public void testExpectedLatestIsCheckedAgainInTheWrite() {
    final VersionSnapshotResult first = create(server("HEAD"));
    assertEquals(expectedLatestSent(first.snapshotUrn()), HEAD.toString());

    final Urn latest = addSnapshot("1", "AAAAAAAB", SERVER);
    headInSet(latest, 1L, SERVER);
    final VersionSnapshotResult next = create(server("1"));
    assertEquals(expectedLatestSent(next.snapshotUrn()), latest.toString());
  }

  @Test
  public void testCreateWithoutExpectedLatestSendsNone() {
    final VersionSnapshotResult result = create(caller("v1", "001"));

    assertNull(expectedLatestSent(result.snapshotUrn()));
  }

  @Test
  public void testMetadataOnAV1AliasColumnIsCopiedUnderTheSamePath() {
    // A nested (v2) field whose column metadata was written on its v1 alias, as lineage and some
    // writers do.
    final String v2Path = "[version=2.0].[type=struct].payload.[type=string].col_a";
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata(v2Path))));
    documentedColumn("payload.col_a");

    final VersionSnapshotResult result = create(server("HEAD"));

    final Urn copy = SchemaFieldUtils.generateSchemaFieldUrn(result.snapshotUrn(), "payload.col_a");
    assertEquals(writtenColumns().keySet(), Set.of(copy));
    assertTrue(writtenColumns().get(copy).contains("documentation"));
  }

  @Test
  public void testColumnCopyWithALongNestedPathIsNotRefused() {
    // The copy's URN passes the 512-character limit, which core doesn't apply to schemaField URNs.
    final String longPath =
        "[version=2.0]" + ".[type=struct].payload".repeat(30) + ".[type=string].col_a";
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata(longPath))));
    documentedColumn(longPath);

    final VersionSnapshotResult result = create(server("HEAD"));

    final Urn copy = SchemaFieldUtils.generateSchemaFieldUrn(result.snapshotUrn(), longPath);
    assertTrue(copy.toString().length() > 512);
    assertTrue(writtenColumns().containsKey(copy));
  }

  @Test
  public void testColumnCapCountsOnlyColumnsWithMetadata() {
    final VersionSnapshotManager small =
        new VersionSnapshotManager(
            entityService, systemContext, snapshotRules, limits(2, 50000, 200000, 5000));
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata("a", "b", "c"))));
    documentedColumn("a");

    final VersionSnapshotResult result =
        small.createVersionSnapshot(userContext, HEAD, server("HEAD"));

    assertEquals(
        writtenColumns().keySet(),
        Set.of(SchemaFieldUtils.generateSchemaFieldUrn(result.snapshotUrn(), "a")));
  }

  @Test
  public void testReferencesToHeadsOwnColumnsPointIntoTheSnapshot() {
    // Fine-grained lineage names three of HEAD's columns: one with metadata (copied), one without
    // (no copy, still a column of the snapshot), and one by the v1 alias of a nested field.
    final String nested = "[version=2.0].[type=struct].payload.[type=string].col_a";
    final DataMap fine = new DataMap();
    fine.put("upstreamType", "FIELD_SET");
    fine.put("downstreamType", "FIELD_SET");
    fine.put(
        "downstreams",
        new DataList(
            List.of(
                "urn:li:schemaField:(" + HEAD + ",id)",
                "urn:li:schemaField:(" + HEAD + ",amount)",
                "urn:li:schemaField:(" + HEAD + ",payload.col_a)")));
    final DataMap lineage = new DataMap();
    lineage.put("upstreams", new DataList());
    lineage.put("fineGrainedLineages", new DataList(List.of(fine)));
    entityResponses.put(
        HEAD,
        response(
            HEAD,
            "dataset",
            Map.of(
                "schemaMetadata",
                schemaMetadata("id", "amount", nested),
                "upstreamLineage",
                lineage)));
    documentedColumn("id");

    final VersionSnapshotResult result = create(server("HEAD"));

    final DataList downstreams =
        written(result.snapshotUrn(), "upstreamLineage")
            .getDataList("fineGrainedLineages")
            .getDataMap(0)
            .getDataList("downstreams");
    assertEquals(
        downstreams,
        new DataList(
            List.of(
                "urn:li:schemaField:(" + result.snapshotUrn() + ",id)",
                "urn:li:schemaField:(" + result.snapshotUrn() + ",amount)",
                "urn:li:schemaField:(" + result.snapshotUrn() + ",payload.col_a)")));
    assertTrue(result.pins().isEmpty(), result.pins().toString());
  }

  /** A structured property definition with the given value type, stored for the create to read. */
  private Urn structuredProperty(String id, String valueType) {
    final Urn property = UrnUtils.getUrn("urn:li:structuredProperty:" + id);
    final StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setQualifiedName(id)
            .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub." + valueType))
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")));
    stored
        .computeIfAbsent(property, k -> new HashMap<>())
        .put(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, new Aspect(definition.data()));
    return property;
  }

  private static DataMap valueAssignment(Urn property, String value) {
    final DataMap assignment = new DataMap();
    assignment.put("propertyUrn", property.toString());
    assignment.put("values", new DataList(List.of(new DataMap(Map.of("string", value)))));
    return assignment;
  }

  @Test
  public void testValuesOfSoftDeletedPropertiesAreNotCopied() {
    final Urn kept = structuredProperty("owner_team", "string");
    final Urn withdrawn = structuredProperty("retired", "string");
    softDelete(withdrawn);
    // A definition that is gone altogether (hard-deleted) keeps its values.
    final Urn missing = UrnUtils.getUrn("urn:li:structuredProperty:gone");
    final DataMap headProperties = new DataMap();
    headProperties.put(
        "properties",
        new DataList(
            List.of(
                valueAssignment(kept, "a"),
                valueAssignment(withdrawn, "b"),
                valueAssignment(missing, "c"))));
    final Urn column = UrnUtils.getUrn("urn:li:schemaField:(" + HEAD + ",id)");
    final DataMap columnProperties = new DataMap();
    columnProperties.put("properties", new DataList(List.of(valueAssignment(withdrawn, "d"))));
    entityResponses.put(
        HEAD,
        response(
            HEAD,
            "dataset",
            Map.of(
                "schemaMetadata",
                schemaMetadata("id"),
                STRUCTURED_PROPERTIES_ASPECT_NAME,
                headProperties)));
    entityResponses.put(
        column,
        response(
            column, "schemaField", Map.of(STRUCTURED_PROPERTIES_ASPECT_NAME, columnProperties)));
    existing.add(column);

    final VersionSnapshotResult result = create(server("HEAD"));

    assertEquals(
        written(result.snapshotUrn(), STRUCTURED_PROPERTIES_ASPECT_NAME).getDataList("properties"),
        new DataList(List.of(valueAssignment(kept, "a"), valueAssignment(missing, "c"))));
    final Urn columnCopy = UrnUtils.getUrn("urn:li:schemaField:(" + result.snapshotUrn() + ",id)");
    assertTrue(
        written(columnCopy, STRUCTURED_PROPERTIES_ASPECT_NAME).getDataList("properties").isEmpty());
  }

  @Test
  public void testUrnValuedStructuredPropertyValuesArePinned() {
    final Urn baseDatasets = structuredProperty("etl.baseDatasets", "urn");
    final Urn note = structuredProperty("note", "string");
    final Urn approvedSource = structuredProperty("etl.approvedSource", "urn");
    new StructuredPropertyDefinition(
            stored.get(approvedSource).get(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME).data())
        .setAllowedValues(
            new PropertyValueArray(
                new PropertyValue().setValue(PrimitivePropertyValue.create(HEAD.toString()))));
    final DataMap properties = new DataMap();
    properties.put(
        "properties",
        new DataList(
            List.of(
                valueAssignment(baseDatasets, HEAD.toString()),
                valueAssignment(note, HEAD.toString()),
                valueAssignment(approvedSource, HEAD.toString()))));
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of(STRUCTURED_PROPERTIES_ASPECT_NAME, properties)));

    final VersionSnapshotResult result = create(server("HEAD"));

    final DataList written =
        written(result.snapshotUrn(), STRUCTURED_PROPERTIES_ASPECT_NAME).getDataList("properties");
    // The URN-valued property follows HEAD into the snapshot; a string that looks like a URN stays,
    // and so does a URN limited to allowed values, which the snapshot's URN would fail.
    assertEquals(written.get(0), valueAssignment(baseDatasets, result.snapshotUrn().toString()));
    assertEquals(written.get(1), valueAssignment(note, HEAD.toString()));
    assertEquals(written.get(2), valueAssignment(approvedSource, HEAD.toString()));
  }

  @Test
  public void testCreateRefusedAfterReadingHeadReleasesItsWritePermits() {
    entityResponses.put(
        HEAD, response(HEAD, "dataset", Map.of("schemaMetadata", schemaMetadata("id"))));
    final int rows = rowsOfOneCreate(HEAD);
    final VersionSnapshotManager exact =
        new VersionSnapshotManager(
            entityService, systemContext, snapshotRules, limits(5000, rows, rows, 50));
    final VersionSnapshotRequest stale =
        VersionSnapshotRequest.builder().expectedLatest("HEAD").ifUnmodifiedSince(NOW - 1).build();

    assertEquals(
        codeOf(() -> exact.createVersionSnapshot(userContext, HEAD, stale)), Code.HEAD_MODIFIED);

    assertEquals(exact.createVersionSnapshot(userContext, HEAD, server("HEAD")).label(), "1");
  }

  @Test
  public void testCreateWaitingForWritePermitsHasNotReadColumns() throws Exception {
    final Urn other = otherHead();
    final Urn otherColumn = SchemaFieldUtils.generateSchemaFieldUrn(other, "id");
    entityResponses.put(
        other, response(other, "dataset", Map.of("schemaMetadata", schemaMetadata("id"))));
    final int rows = Math.max(rowsOfOneCreate(HEAD), rowsOfOneCreate(other));
    whileHeadIsBeingCreated(
        rows,
        limited -> {
          clearInvocations(entityService);
          assertEquals(
              codeOf(() -> limited.createVersionSnapshot(userContext, other, server("HEAD"))),
              Code.CREATE_LIMIT_REACHED);
          verify(entityService, never())
              .getEntitiesV2(
                  any(OperationContext.class),
                  eq("schemaField"),
                  argThat(columns -> columns.contains(otherColumn)),
                  anySet(),
                  anyBoolean());
        });
  }

  @Test
  public void testCreateIsRefusedOnCassandra() {
    final VersionSnapshotManager onCassandra =
        new VersionSnapshotManager(
            entityService,
            systemContext,
            snapshotRules,
            new VersionSnapshotLimits(5000, 50000, 200000, 5000, true));

    assertEquals(
        codeOf(() -> onCassandra.createVersionSnapshot(userContext, HEAD, server("HEAD"))),
        Code.UNSUPPORTED_BACKEND);
    assertNothingWritten();
  }

  // ---- feature flag ----

  @Test
  public void testEveryMethodFailsWhenSnapshottingIsDisabled() {
    final EntityVersioningServiceImpl disabled =
        new EntityVersioningServiceImpl(
            entityService, systemContext, snapshotRules, DEFAULT_LIMITS, false);

    assertEquals(
        codeOf(() -> disabled.createVersionSnapshot(userContext, HEAD, server("HEAD"))),
        Code.FEATURE_DISABLED);
    assertEquals(
        codeOf(() -> disabled.resolveVersion(userContext, HEAD, "HEAD")), Code.FEATURE_DISABLED);
    assertEquals(
        codeOf(() -> disabled.listCurrentVersions(userContext, "dataset", 10, null)),
        Code.FEATURE_DISABLED);
    assertEquals(
        codeOf(() -> disabled.batchResolveVersions(userContext, List.of())), Code.FEATURE_DISABLED);
    assertTrue(disabled.snapshotAsOfTimestamp(HEAD).isEmpty());
    assertNothingWritten();
  }

  @Test
  public void testBatchResolveRethrowsFailuresThatAreNotVersioningRules() {
    when(aspectRetriever.getLatestSystemAspects(any(OperationFingerprint.class), any()))
        .thenThrow(new IllegalStateException("storage down"));

    expectThrows(
        IllegalStateException.class,
        () ->
            service.batchResolveVersions(
                userContext, List.of(new BatchResolveItem(HEAD, "latest"))));
  }

  // ---- resolve / batch / list ----

  @Test
  public void testResolveHeadLatestLabelAndUnknown() {
    final Urn snapshot = addSnapshot("1", "AAAAAAAB", SERVER);
    headInSet(snapshot, 1L, SERVER);

    assertEquals(manager.resolveVersion(userContext, HEAD, "HEAD").entityUrn(), HEAD);
    assertEquals(manager.resolveVersion(userContext, HEAD, "latest").entityUrn(), snapshot);
    assertEquals(manager.resolveVersion(userContext, HEAD, "1").entityUrn(), snapshot);
    assertNull(manager.resolveVersion(userContext, HEAD, "9").entityUrn());
    assertEquals(
        codeOf(() -> manager.resolveVersion(userContext, snapshot, "HEAD")), Code.NOT_LIVE);
  }

  @Test
  public void testResolveIgnoresARegularVersionInTheSnapshotSet() {
    final Urn regular = snapshotUrn("1");
    existing.add(regular);
    stored
        .computeIfAbsent(regular, k -> new HashMap<>())
        .put(VERSION_PROPERTIES_ASPECT_NAME, versionProperties("1", "AAAAAAAB", false, SERVER));
    headInSet(regular, null, SERVER);

    assertNull(manager.resolveVersion(userContext, HEAD, "1").entityUrn());
    assertEquals(manager.resolveVersion(userContext, HEAD, "latest").entityUrn(), HEAD);
  }

  @Test
  public void testCreateTreatsARegularLatestAsHead() {
    final Urn regular = snapshotUrn("r");
    existing.add(regular);
    stored
        .computeIfAbsent(regular, k -> new HashMap<>())
        .put(VERSION_PROPERTIES_ASPECT_NAME, versionProperties("r", "AAAAAAAB", false, SERVER));
    headInSet(regular, null, SERVER);

    // resolveVersion reports HEAD as latest here, so create must accept that expectation.
    assertEquals(manager.resolveVersion(userContext, HEAD, "latest").entityUrn(), HEAD);
    assertEquals(create(server("HEAD")).label(), "1");
    // The new snapshot still sorts above the regular latest, so it supersedes it.
    final MCPItem snapshotWrite =
        batchCaptor.getValue().getMCPItems().stream()
            .filter(
                i ->
                    i.getUrn().equals(snapshotUrn("1"))
                        && i.getAspectName().equals(VERSION_PROPERTIES_ASPECT_NAME))
            .findFirst()
            .orElseThrow();
    assertTrue(
        new VersionProperties(snapshotWrite.getRecordTemplate().data())
                .getSortId()
                .compareTo("AAAAAAAB")
            > 0);
  }

  @Test
  public void testCallerCreateMustSortAboveARegularLatest() {
    final Urn regular = snapshotUrn("r");
    existing.add(regular);
    stored
        .computeIfAbsent(regular, k -> new HashMap<>())
        .put(VERSION_PROPERTIES_ASPECT_NAME, versionProperties("r", "200", false, CALLER));
    headInSet(regular, null, CALLER);

    assertEquals(
        codeOf(() -> create(VersionSnapshotRequest.builder().label("1.0").sortId("150").build())),
        Code.SORT_ID_NOT_ABOVE_LATEST);
    // expectedLatest is checked against the latest snapshot, which is still HEAD.
    assertEquals(
        create(
                VersionSnapshotRequest.builder()
                    .label("1.0")
                    .sortId("300")
                    .expectedLatest("HEAD")
                    .build())
            .label(),
        "1.0");
  }

  @Test
  public void testAsOfTimestampIsTheSnapshotsCreationTime() {
    final Urn snapshot = addSnapshot("1", "AAAAAAAB", SERVER);
    final VersionProperties vp =
        new VersionProperties(stored.get(snapshot).get(VERSION_PROPERTIES_ASPECT_NAME).data())
            .setMetadataCreatedTimestamp(new AuditStamp().setTime(NOW).setActor(HEAD));
    stored.get(snapshot).put(VERSION_PROPERTIES_ASPECT_NAME, new Aspect(vp.data()));
    headInSet(snapshot, 1L, SERVER);

    assertEquals(service.snapshotAsOfTimestamp(snapshot), Optional.of(NOW));
    assertTrue(service.snapshotAsOfTimestamp(HEAD).isEmpty());
  }

  private void softDelete(Urn urn) {
    stored
        .computeIfAbsent(urn, k -> new HashMap<>())
        .put(STATUS_ASPECT_NAME, new Aspect(new Status().setRemoved(true).data()));
  }

  @Test
  public void testResolveNeverReturnsASoftDeletedUnversionedEntity() {
    softDelete(HEAD);

    assertNull(manager.resolveVersion(userContext, HEAD, "HEAD").entityUrn());
    assertNull(manager.resolveVersion(userContext, HEAD, "latest").entityUrn());
  }

  @Test
  public void testResolveNeverReturnsASoftDeletedHead() {
    final Urn snapshot = addSnapshot("1", "AAAAAAAB", SERVER);
    headInSet(snapshot, 1L, SERVER);
    softDelete(HEAD);

    assertNull(manager.resolveVersion(userContext, HEAD, "HEAD").entityUrn());
    // The snapshots stay reachable through HEAD.
    assertEquals(manager.resolveVersion(userContext, HEAD, "latest").entityUrn(), snapshot);
    assertEquals(manager.resolveVersion(userContext, HEAD, "1").entityUrn(), snapshot);
  }

  @Test
  public void testResolveLatestOfASoftDeletedSnapshotIsNotFound() {
    addSnapshot("1", "AAAAAAAB", SERVER);
    final Urn newest = addSnapshot("2", "AAAAAAAC", SERVER);
    headInSet(newest, 2L, SERVER);
    softDelete(newest);

    // No fallback to HEAD or the older snapshot: the stored latest pointer is repaired elsewhere.
    final ResolvedVersion latest = manager.resolveVersion(userContext, HEAD, "latest");
    assertEquals(latest.label(), "2");
    assertNull(latest.entityUrn());
    assertNull(manager.resolveVersion(userContext, HEAD, "2").entityUrn());
    assertEquals(manager.resolveVersion(userContext, HEAD, "1").entityUrn(), snapshotUrn("1"));
  }

  @Test
  public void testResolveLatestOfSetWithoutSnapshotIsHead() {
    headInSet(HEAD, null, SERVER);

    assertEquals(manager.resolveVersion(userContext, HEAD, "latest").entityUrn(), HEAD);
  }

  @Test
  public void testResolveRejectsAColumnSnapshot() {
    final Urn columnCopy = UrnUtils.getUrn("urn:li:schemaField:(" + snapshotUrn("1") + ",col_a)");
    existing.add(columnCopy);
    markedSnapshots.add(columnCopy);

    assertEquals(
        codeOf(() -> manager.resolveVersion(userContext, columnCopy, "HEAD")), Code.NOT_LIVE);
    assertEquals(
        codeOf(() -> manager.resolveVersion(userContext, columnCopy, "latest")), Code.NOT_LIVE);
  }

  @Test
  public void testResolveUnversionedEntity() {
    assertEquals(manager.resolveVersion(userContext, HEAD, "HEAD").entityUrn(), HEAD);
    assertEquals(manager.resolveVersion(userContext, HEAD, "latest").entityUrn(), HEAD);
    assertNull(manager.resolveVersion(userContext, HEAD, "1").entityUrn());
    final Urn missing = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.gone,PROD)");
    assertNull(manager.resolveVersion(userContext, missing, "HEAD").entityUrn());
  }

  @Test
  public void testBatchResolveReportsBadItemsWithoutFailingTheCall() {
    final Urn snapshot = addSnapshot("1", "AAAAAAAB", SERVER);
    headInSet(snapshot, 1L, SERVER);

    final List<BatchResolveResult> results =
        service.batchResolveVersions(
            userContext,
            List.of(
                new BatchResolveItem(HEAD, "latest"),
                new BatchResolveItem(snapshot, "HEAD"),
                new BatchResolveItem(HEAD, "1")));

    assertEquals(results.size(), 3);
    assertNotNull(results.get(0).resolved());
    assertEquals(results.get(1).errorCode(), Code.NOT_LIVE);
    assertEquals(results.get(2).resolved().entityUrn(), snapshot);
  }

  @Test
  public void testBatchResolveOfMixedTypesReadsEachType() {
    final Urn column = UrnUtils.getUrn("urn:li:schemaField:(" + HEAD + ",id)");
    final Urn columnCopy = UrnUtils.getUrn("urn:li:schemaField:(" + HEAD + ",copy)");
    existing.add(column);
    existing.add(columnCopy);
    markedSnapshots.add(columnCopy);

    final List<BatchResolveResult> results =
        service.batchResolveVersions(
            userContext,
            List.of(
                new BatchResolveItem(HEAD, "HEAD"),
                new BatchResolveItem(column, "HEAD"),
                new BatchResolveItem(columnCopy, "HEAD")));

    assertEquals(results.get(0).resolved().entityUrn(), HEAD);
    assertEquals(results.get(1).resolved().entityUrn(), column);
    assertEquals(results.get(2).errorCode(), Code.NOT_LIVE);
  }

  @Test
  public void testAsOfTimestampAnswersWithSnapshottingDisabled() {
    final Urn snapshot = addSnapshot("1", "AAAAAAAB", SERVER);
    final VersionProperties vp =
        new VersionProperties(stored.get(snapshot).get(VERSION_PROPERTIES_ASPECT_NAME).data())
            .setMetadataCreatedTimestamp(new AuditStamp().setTime(NOW).setActor(HEAD));
    stored.get(snapshot).put(VERSION_PROPERTIES_ASPECT_NAME, new Aspect(vp.data()));
    headInSet(snapshot, 1L, SERVER);
    final EntityVersioningServiceImpl disabled =
        new EntityVersioningServiceImpl(
            entityService, systemContext, snapshotRules, DEFAULT_LIMITS, false);

    assertEquals(disabled.snapshotAsOfTimestamp(snapshot), Optional.of(NOW));
  }

  @Test
  public void testBatchResolveComparesEachTypeInItsOwnRead() {
    final Urn datasetSet = UrnUtils.getUrn("urn:li:versionSet:(datasets,dataset)");
    final Urn datasetMember =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.v1,PROD)");
    final Urn modelSet = UrnUtils.getUrn("urn:li:versionSet:(models,mlModel)");
    final Urn modelMember =
        UrnUtils.getUrn("urn:li:mlModel:(urn:li:dataPlatform:sagemaker,my_model,PROD)");
    appendOnlyMember(datasetSet, datasetMember, "v1");
    appendOnlyMember(modelSet, modelMember, "v1");
    appendOnlySetWithLatest(datasetSet, datasetMember);
    appendOnlySetWithLatest(modelSet, modelMember);
    clearInvocations(aspectRetriever);

    manager.resolveVersions(
        userContext,
        List.of(
            new BatchResolveItem(datasetMember, "latest"),
            new BatchResolveItem(modelMember, "latest")));

    final ArgumentCaptor<Set<Urn>> reads = ArgumentCaptor.forClass(Set.class);
    verify(aspectRetriever, atLeastOnce())
        .getLatestAspectObjects(any(OperationFingerprint.class), reads.capture(), anySet());
    for (Set<Urn> read : reads.getAllValues()) {
      assertEquals(
          read.stream().map(Urn::getEntityType).distinct().count(), 1L, "one type per read");
    }
  }

  @Test
  public void testResolveLatestOfAHardDeletedAppendOnlyMemberIsNotFound() {
    final Urn appendOnlySet = UrnUtils.getUrn("urn:li:versionSet:(appendOnly,dataset)");
    final Urn member = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.v1,PROD)");
    final Urn deleted = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.v2,PROD)");
    appendOnlyMember(appendOnlySet, member, "v1");
    appendOnlySetWithLatest(appendOnlySet, deleted);

    assertNull(manager.resolveVersion(userContext, member, "latest").entityUrn());
  }

  @Test
  public void testResolveLatestOfAHardDeletedSnapshotIsNotFound() {
    headInSet(snapshotUrn("2"), 2L, SERVER);

    assertNull(manager.resolveVersion(userContext, HEAD, "latest").entityUrn());
  }

  private void appendOnlySetWithLatest(Urn versionSet, Urn latest) {
    stored.put(
        versionSet,
        Map.of(
            VERSION_SET_PROPERTIES_ASPECT_NAME,
            new Aspect(
                new VersionSetProperties().setVersioningScheme(CALLER).setLatest(latest).data())));
  }

  @Test
  public void testBatchResolveAnswersEachItemInAFixedNumberOfReads() {
    final Urn snapshot = addSnapshot("1", "AAAAAAAB", SERVER);
    headInSet(snapshot, 1L, SERVER);
    final Urn appendOnlySet = UrnUtils.getUrn("urn:li:versionSet:(appendOnly,dataset)");
    final Urn member = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.v1,PROD)");
    final Urn newestMember =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.v2,PROD)");
    appendOnlyMember(appendOnlySet, member, "v1");
    appendOnlyMember(appendOnlySet, newestMember, "v2");
    stored.put(
        appendOnlySet,
        Map.of(
            VERSION_SET_PROPERTIES_ASPECT_NAME,
            new Aspect(
                new VersionSetProperties()
                    .setVersioningScheme(CALLER)
                    .setLatest(newestMember)
                    .data())));
    when(searchService.scrollAcrossEntities(
            any(OperationContext.class), anyList(), any(), any(), anyList(), any(), any(), any()))
        .thenReturn(
            new ScrollResult()
                .setEntities(
                    new SearchEntityArray(List.of(new SearchEntity().setEntity(newestMember)))));
    final Urn unversioned = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.p,PROD)");
    existing.add(unversioned);
    final Urn missing = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.gone,PROD)");
    final Urn liveColumn = UrnUtils.getUrn("urn:li:schemaField:(" + HEAD + ",col_a)");
    existing.add(liveColumn);
    final Urn columnCopy = UrnUtils.getUrn("urn:li:schemaField:(" + snapshot + ",col_a)");
    existing.add(columnCopy);
    markedSnapshots.add(columnCopy);
    final List<BatchResolveItem> items =
        List.of(
            new BatchResolveItem(HEAD, "HEAD"),
            new BatchResolveItem(HEAD, "latest"),
            new BatchResolveItem(HEAD, "1"),
            new BatchResolveItem(HEAD, "9"),
            new BatchResolveItem(member, "LATEST"),
            new BatchResolveItem(member, "v2"),
            new BatchResolveItem(unversioned, "latest"),
            new BatchResolveItem(missing, "HEAD"),
            new BatchResolveItem(snapshot, "HEAD"),
            new BatchResolveItem(UrnUtils.getUrn("urn:li:nope:x"), "HEAD"),
            new BatchResolveItem(HEAD, "latest"),
            new BatchResolveItem(liveColumn, "HEAD"),
            new BatchResolveItem(columnCopy, "HEAD"));
    final List<Object> expected =
        List.of(
            new ResolvedVersion(HEAD, "HEAD", HEAD),
            new ResolvedVersion(HEAD, "1", snapshot),
            new ResolvedVersion(HEAD, "1", snapshot),
            new ResolvedVersion(HEAD, "9", null),
            new ResolvedVersion(member, "v2", newestMember),
            new ResolvedVersion(member, "v2", newestMember),
            new ResolvedVersion(unversioned, null, unversioned),
            new ResolvedVersion(missing, null, null),
            Code.NOT_LIVE,
            Code.NOT_SNAPSHOTTABLE,
            new ResolvedVersion(HEAD, "1", snapshot),
            new ResolvedVersion(liveColumn, null, liveColumn),
            Code.NOT_LIVE);
    clearInvocations(aspectRetriever);

    final List<BatchResolveResult> results = manager.resolveVersions(userContext, items);

    assertEquals(results.size(), expected.size());
    for (int i = 0; i < results.size(); i++) {
      final BatchResolveResult result = results.get(i);
      final Object actual = result.errorCode() != null ? result.errorCode() : result.resolved();
      assertEquals(actual, expected.get(i), "item " + i + " " + items.get(i));
    }
    // Key, versionProperties and status (one read per entity type: datasets and columns), sets,
    // then the versions compared against.
    verify(aspectRetriever, times(2))
        .getLatestSystemAspects(any(OperationFingerprint.class), any());
    verify(aspectRetriever, never()).entityExists(any(OperationFingerprint.class), anySet());
    verify(aspectRetriever, times(2))
        .getLatestAspectObjects(any(OperationFingerprint.class), anySet(), anySet());
    verify(aspectRetriever, never())
        .getLatestAspectObject(any(OperationFingerprint.class), any(Urn.class), any(String.class));
    // The label lookup in the append-only set ran as the caller, not as the system.
    verify(searchService, atLeastOnce())
        .scrollAcrossEntities(
            argThat(ctx -> ctx.getRequestContext() == userContext.getRequestContext()),
            anyList(),
            any(),
            any(),
            anyList(),
            any(),
            any(),
            any());
  }

  private void appendOnlyMember(Urn versionSet, Urn member, String label) {
    existing.add(member);
    stored
        .computeIfAbsent(member, k -> new HashMap<>())
        .put(
            VERSION_PROPERTIES_ASPECT_NAME,
            new Aspect(
                new VersionProperties()
                    .setVersionSet(versionSet)
                    .setVersion(new VersionTag().setVersionTag(label))
                    .setSortId(label)
                    .setVersioningScheme(CALLER)
                    .data()));
  }

  @Test
  public void testBatchResolveRejectsOversizedBatch() {
    final List<BatchResolveItem> items = new ArrayList<>();
    for (int i = 0; i <= 1000; i++) {
      items.add(new BatchResolveItem(HEAD, "HEAD"));
    }
    expectThrows(
        IllegalArgumentException.class, () -> service.batchResolveVersions(userContext, items));
  }

  @Test
  public void testListCurrentVersionsTreatsARegularLatestAsHead() {
    final Urn regular = snapshotUrn("1");
    existing.add(regular);
    stored
        .computeIfAbsent(regular, k -> new HashMap<>())
        .put(VERSION_PROPERTIES_ASPECT_NAME, versionProperties("1", "AAAAAAAB", false, SERVER));
    headInSet(regular, null, SERVER);
    when(searchService.scrollAcrossEntities(
            any(OperationContext.class), anyList(), any(), any(), anyList(), any(), any(), any()))
        .thenReturn(
            new ScrollResult()
                .setEntities(new SearchEntityArray(List.of(new SearchEntity().setEntity(HEAD)))));

    assertEquals(
        service.listCurrentVersions(userContext, "dataset", 10, null).results(),
        List.of(new ResolvedVersion(HEAD, "HEAD", HEAD)));
  }

  @Test
  public void testListCurrentVersionsClampsPageSize() {
    when(searchService.scrollAcrossEntities(
            any(OperationContext.class), anyList(), any(), any(), anyList(), any(), any(), any()))
        .thenReturn(new ScrollResult().setEntities(new SearchEntityArray()));

    service.listCurrentVersions(userContext, "dataset", 50_000, null);
    service.listCurrentVersions(userContext, "dataset", 0, null);

    final ArgumentCaptor<Integer> sizes = ArgumentCaptor.forClass(Integer.class);
    verify(searchService, times(2))
        .scrollAcrossEntities(
            any(OperationContext.class),
            anyList(),
            any(),
            any(),
            anyList(),
            any(),
            any(),
            sizes.capture());
    assertEquals(sizes.getAllValues(), List.of(1000, 1));
  }

  @Test
  public void testBatchResolveFailsOnlyTheItemOfAnUnknownEntityType() {
    final List<BatchResolveResult> results =
        service.batchResolveVersions(
            userContext,
            List.of(
                new BatchResolveItem(UrnUtils.getUrn("urn:li:nope:x"), "HEAD"),
                new BatchResolveItem(HEAD, "HEAD")));

    assertEquals(results.get(0).errorCode(), Code.NOT_SNAPSHOTTABLE);
    assertEquals(results.get(1).resolved().entityUrn(), HEAD);
  }
}
