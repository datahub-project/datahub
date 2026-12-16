package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.lifecycle.LifecycleStageSettings;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.MCLItemImpl;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.PegasusUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestSystemAspect;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Stored state, search index and batch builders for tests of the versioning side effects. The
 * stored state is what the primary store returns; the index is what a scroll of a version set
 * returns, in the order given (the real index sorts by sortId, then urn, both descending).
 */
public final class VersionSetFixture {

  public static final TestEntityRegistry REGISTRY = new TestEntityRegistry();

  public static final Urn HIDDEN_STAGE = UrnUtils.getUrn("urn:li:lifecycleStageType:DRAFT");
  public static final Urn VISIBLE_STAGE = UrnUtils.getUrn("urn:li:lifecycleStageType:PUBLISHED");

  /** A stage with no stored settings: it counts as visible. */
  public static final Urn STAGE_WITHOUT_SETTINGS =
      UrnUtils.getUrn("urn:li:lifecycleStageType:NO_SETTINGS");

  /** A stage whose settings can't be read: every read of it throws. */
  public static final Urn UNREADABLE_STAGE =
      UrnUtils.getUrn("urn:li:lifecycleStageType:UNREADABLE");

  public static final AspectPluginConfig VERSION_PROPERTIES_CONFIG =
      config(VersionPropertiesSideEffect.class, VERSION_PROPERTIES_ASPECT_NAME);
  public static final AspectPluginConfig LIFECYCLE_CONFIG =
      config(LifecycleVersionSideEffect.class, STATUS_ASPECT_NAME);

  private final Map<Urn, List<RecordTemplate>> data = new LinkedHashMap<>();
  private final Map<Urn, Map<String, SystemMetadata>> systemMetadata = new HashMap<>();
  private final Map<Urn, List<Urn>> index = new HashMap<>();
  private final AtomicInteger scrolls = new AtomicInteger();
  private final List<Read> reads = new ArrayList<>();

  /** One aspect of one URN read from the primary store. */
  public record Read(Urn urn, String aspectName) {}

  private final Set<Urn> unreadable = new java.util.HashSet<>();
  private final Set<Urn> indexedAsHidden = new java.util.HashSet<>();
  private boolean searchFails = false;

  public VersionSetFixture() {
    stored(
        HIDDEN_STAGE,
        new LifecycleStageTypeInfo()
            .setName("Draft")
            .setSettings(new LifecycleStageSettings().setHideInSearch(true)));
    stored(
        VISIBLE_STAGE,
        new LifecycleStageTypeInfo()
            .setName("Published")
            .setSettings(new LifecycleStageSettings().setHideInSearch(false)));
  }

  public static Urn dataset(String name) {
    return UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + name + ",PROD)");
  }

  public static Urn versionSet(String id) {
    return UrnUtils.getUrn("urn:li:versionSet:(" + id + ",dataset)");
  }

  public static VersionProperties version(Urn set, String sortId) {
    return new VersionProperties()
        .setVersionSet(set)
        .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
        .setVersion(new VersionTag().setVersionTag(sortId))
        .setSortId(sortId);
  }

  public static VersionProperties version(Urn set, String sortId, @Nullable Boolean isLatest) {
    final VersionProperties properties = version(set, sortId);
    if (isLatest != null) {
      properties.setIsLatest(isLatest);
    }
    return properties;
  }

  public static VersionProperties snapshot(Urn set, String label, String sortId) {
    return new VersionProperties()
        .setVersionSet(set)
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setVersion(new VersionTag().setVersionTag(label))
        .setSortId(sortId)
        .setIsSnapshot(true);
  }

  public static VersionProperties head(Urn set) {
    return new VersionProperties()
        .setVersionSet(set)
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setVersion(new VersionTag().setVersionTag(VersionSnapshotMarker.HEAD_LABEL))
        .setSortId("ZZZZZZZZ");
  }

  public static VersionSetProperties classicSet(Urn latest) {
    return new VersionSetProperties()
        .setLatest(latest)
        .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
  }

  public static VersionSetProperties headSet(Urn head, Urn latest) {
    return new VersionSetProperties()
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setHead(head)
        .setUrnKeyField("name")
        .setLastServerLabel(1L)
        .setLatest(latest)
        .setCustomProperties(new StringMap(Map.of("owner", "team-a")));
  }

  public static Status hidden() {
    return new Status().setLifecycleStage(HIDDEN_STAGE);
  }

  public static Status inStage(Urn stage) {
    return new Status().setLifecycleStage(stage);
  }

  /** System metadata of a write to snapshot {@code snapshot}, as the snapshot service sends it. */
  public static SystemMetadata markedFor(Urn snapshot) {
    final SystemMetadata systemMetadata = runId("snapshot-run");
    VersionSnapshotMarker.mark(systemMetadata, snapshot);
    final StringMap properties = new StringMap(systemMetadata.getProperties());
    properties.put(VersionSnapshotMarker.NAMING_HINT_KEY, "name");
    systemMetadata.setProperties(properties);
    return systemMetadata;
  }

  /** What the snapshot create call puts on a first snapshot's versionProperties item. */
  public static SystemMetadata firstSnapshotOf(Urn snapshot, Urn head) {
    final SystemMetadata systemMetadata = markedFor(snapshot);
    final StringMap properties = new StringMap(systemMetadata.getProperties());
    properties.put(VersionSnapshotMarker.HEAD_KEY, head.toString());
    systemMetadata.setProperties(properties);
    return systemMetadata;
  }

  public static SystemMetadata runId(String runId) {
    return new SystemMetadata().setRunId(runId).setLastObserved(1L);
  }

  public static OperationContext rollbackContext() {
    final OperationContext system = TestOperationContexts.systemContextNoSearchAuthorization();
    return system.toBuilder()
        .validationContext(
            system.getValidationContext().toBuilder().isRollbackDeletion(true).build())
        .build(system.getSessionActorContext(), false);
  }

  // ---------------------------------------------------------------------------
  // Stored state and index
  // ---------------------------------------------------------------------------

  /** Adds stored aspects of {@code urn}. */
  public VersionSetFixture stored(Urn urn, RecordTemplate... aspects) {
    data.computeIfAbsent(urn, k -> new ArrayList<>()).addAll(List.of(aspects));
    return this;
  }

  /** Replaces the stored aspect of {@code urn} of the same type, as a committed write does. */
  public VersionSetFixture replace(Urn urn, RecordTemplate aspect) {
    final String aspectName = PegasusUtils.getAspectNameFromSchema(aspect.schema());
    final List<RecordTemplate> aspects = data.computeIfAbsent(urn, k -> new ArrayList<>());
    aspects.removeIf(a -> PegasusUtils.getAspectNameFromSchema(a.schema()).equals(aspectName));
    aspects.add(aspect);
    return this;
  }

  /** Stores {@code aspect} of {@code urn} with the given system metadata (e.g. its run id). */
  public VersionSetFixture stored(Urn urn, RecordTemplate aspect, SystemMetadata metadata) {
    stored(urn, aspect);
    systemMetadata
        .computeIfAbsent(urn, k -> new HashMap<>())
        .put(PegasusUtils.getAspectNameFromSchema(aspect.schema()), metadata);
    return this;
  }

  /** What a scroll of {@code set} returns, in this order. */
  public VersionSetFixture indexed(Urn set, Urn... members) {
    index.put(set, List.of(members));
    return this;
  }

  public int scrolls() {
    return scrolls.get();
  }

  /** The URNs whose {@code aspectName} was read from the primary store, in read order. */
  public List<Urn> reads(String aspectName) {
    return reads.stream().filter(r -> r.aspectName().equals(aspectName)).map(Read::urn).toList();
  }

  private void recordReads(Set<Urn> urns, Set<String> aspectNames) {
    for (Urn urn : urns) {
      for (String aspectName : aspectNames) {
        reads.add(new Read(urn, aspectName));
      }
    }
  }

  /**
   * Whether {@code urn} is visible by its stored status, as the index's default visibility filters
   * see it: not soft-deleted and not in {@link #HIDDEN_STAGE}.
   */
  private boolean storedVisible(Urn urn) {
    for (RecordTemplate aspect : data.getOrDefault(urn, List.of())) {
      if (aspect instanceof Status status) {
        return !status.isRemoved()
            && !(status.hasLifecycleStage() && HIDDEN_STAGE.equals(status.getLifecycleStage()));
      }
    }
    return true;
  }

  /**
   * The index shows {@code members} soft-deleted, whatever their stored status: a status change
   * whose index update hasn't been consumed yet (a stale index).
   */
  public VersionSetFixture indexedAsHidden(Urn... members) {
    indexedAsHidden.addAll(List.of(members));
    return this;
  }

  /** Every read that includes {@code urn} throws, as a failed primary-store read would. */
  public VersionSetFixture unreadable(Urn urn) {
    unreadable.add(urn);
    return this;
  }

  /** Every scroll of the index throws. */
  public VersionSetFixture searchFails() {
    searchFails = true;
    return this;
  }

  public MockAspectRetriever aspectRetriever() {
    final MockAspectRetriever retriever =
        new MockAspectRetriever(data) {
          @Nonnull
          @Override
          public Map<Urn, Map<String, Aspect>> getLatestAspectObjects(
              @Nonnull OperationFingerprint context, Set<Urn> urns, Set<String> aspectNames) {
            recordReads(urns, aspectNames);
            if (urns.contains(UNREADABLE_STAGE)) {
              throw new IllegalStateException("stage settings unavailable");
            }
            if (urns.stream().anyMatch(unreadable::contains)) {
              throw new IllegalStateException("primary store read failed");
            }
            return super.getLatestAspectObjects(context, urns, aspectNames);
          }

          @Nonnull
          @Override
          public Map<Urn, Map<String, SystemAspect>> getLatestSystemAspects(
              @Nonnull OperationFingerprint context, Map<Urn, Set<String>> urnAspectNames) {
            urnAspectNames.forEach((urn, aspectNames) -> recordReads(Set.of(urn), aspectNames));
            final Map<Urn, Map<String, SystemAspect>> result =
                new HashMap<>(super.getLatestSystemAspects(context, urnAspectNames));
            systemMetadata.forEach(
                (urn, byAspect) ->
                    byAspect.forEach(
                        (aspectName, metadata) -> {
                          final SystemAspect stored =
                              result.getOrDefault(urn, Map.of()).get(aspectName);
                          if (stored != null) {
                            final Map<String, SystemAspect> aspects =
                                new HashMap<>(result.get(urn));
                            aspects.put(
                                aspectName,
                                TestSystemAspect.builder()
                                    .urn(urn)
                                    .version(stored.getVersion())
                                    .recordTemplate(stored.getRecordTemplate())
                                    .systemMetadata(metadata)
                                    .auditStamp(stored.getAuditStamp())
                                    .build());
                            result.put(urn, aspects);
                          }
                        }));
            return result;
          }
        };
    retriever.setEntityRegistry(REGISTRY);
    return retriever;
  }

  public SearchRetriever searchRetriever() {
    final SearchRetriever search = mock(SearchRetriever.class);
    when(search.scroll(anyList(), any(Filter.class), any(), anyInt(), anyList(), any()))
        .thenAnswer(
            invocation -> {
              scrolls.incrementAndGet();
              if (searchFails) {
                throw new IllegalStateException("search unavailable");
              }
              final Urn set = versionSetOf(invocation.getArgument(1));
              final String scrollId = invocation.getArgument(2);
              final int count = invocation.getArgument(3);
              final SearchFlags flags = invocation.getArgument(5);
              // Default visibility (soft-deleted and hidden-stage members left out) follows the
              // stored status, unless the index is stale ({@link #indexedAsHidden}); asking for
              // them includes every indexed member.
              final boolean defaultVisibility =
                  flags != null
                      && Boolean.FALSE.equals(flags.isIncludeSoftDeleted())
                      && Boolean.FALSE.equals(flags.isIncludeHiddenLifecycleStages());
              final List<Urn> matching =
                  index.getOrDefault(set, List.of()).stream()
                      .filter(
                          member ->
                              !defaultVisibility
                                  || (storedVisible(member) && !indexedAsHidden.contains(member)))
                      .toList();
              final int from = scrollId == null ? 0 : Integer.parseInt(scrollId);
              final int to = Math.min(matching.size(), from + count);
              final SearchEntityArray entities = new SearchEntityArray();
              for (Urn member : matching.subList(Math.min(from, to), to)) {
                entities.add(new SearchEntity().setEntity(member));
              }
              final ScrollResult result = new ScrollResult();
              result.setEntities(entities);
              result.setNumEntities(matching.size());
              result.setPageSize(entities.size());
              if (to < matching.size()) {
                result.setScrollId(String.valueOf(to));
              }
              return result;
            });
    return search;
  }

  public RetrieverContext context() {
    return RetrieverContext.builder()
        .aspectRetriever(aspectRetriever())
        .searchRetriever(searchRetriever())
        .graphRetriever(mock(GraphRetriever.class))
        .build();
  }

  @Nullable
  private static Urn versionSetOf(Filter filter) {
    for (ConjunctiveCriterion conjunction : filter.getOr()) {
      for (Criterion criterion : conjunction.getAnd()) {
        if (VERSION_SET_FIELD_NAME.equals(criterion.getField())) {
          return UrnUtils.getUrn(criterion.getValues().get(0));
        }
      }
    }
    return null;
  }

  // ---------------------------------------------------------------------------
  // Batch items
  // ---------------------------------------------------------------------------

  public static ChangeItemImpl versionWrite(Urn urn, VersionProperties properties) {
    return versionWrite(urn, properties, null, runId("run-1"));
  }

  public static ChangeItemImpl versionWrite(
      Urn urn, VersionProperties properties, @Nullable VersionProperties previous) {
    return versionWrite(urn, properties, previous, runId("run-1"));
  }

  public static ChangeItemImpl versionWrite(
      Urn urn,
      VersionProperties properties,
      @Nullable VersionProperties previous,
      @Nullable SystemMetadata metadata) {
    return item(urn, VERSION_PROPERTIES_ASPECT_NAME, properties, previous, metadata);
  }

  public static ChangeItemImpl statusWrite(Urn urn, Status status, @Nullable Status previous) {
    return item(urn, STATUS_ASPECT_NAME, status, previous, runId("run-1"));
  }

  private static ChangeItemImpl item(
      Urn urn,
      String aspectName,
      RecordTemplate aspect,
      @Nullable RecordTemplate previous,
      @Nullable SystemMetadata metadata) {
    final EntitySpec entitySpec = REGISTRY.getEntitySpec(urn.getEntityType());
    final MockAspectRetriever empty = new MockAspectRetriever(new HashMap<>());
    empty.setEntityRegistry(REGISTRY);
    return ChangeItemImpl.builder()
        .urn(urn)
        .aspectName(aspectName)
        .entitySpec(entitySpec)
        .aspectSpec(entitySpec.getAspectSpec(aspectName))
        .changeType(ChangeType.UPSERT)
        .recordTemplate(aspect)
        .previousSystemAspect(
            previous == null
                ? null
                : TestSystemAspect.builder()
                    .urn(urn)
                    .version(0)
                    .recordTemplate(previous)
                    .entitySpec(entitySpec)
                    .aspectSpec(entitySpec.getAspectSpec(aspectName))
                    .systemMetadata(new SystemMetadata().setVersion("1"))
                    .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                    .build())
        .systemMetadata(metadata)
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .build(empty);
  }

  /** A change log of {@code urn}'s {@code aspect}, as a rollback restore or delete emits it. */
  public static MCLItem changeLog(
      Urn urn,
      String aspectName,
      ChangeType changeType,
      @Nullable RecordTemplate aspect,
      @Nullable RecordTemplate previous,
      SystemMetadata metadata) {
    return changeLog(urn, aspectName, changeType, aspect, previous, metadata, metadata);
  }

  /**
   * A DELETE change log of {@code urn}'s {@code aspectName}, as a delete emits it: no new value,
   * the removed value and its system metadata as previous.
   */
  public static MCLItem deleteLog(
      Urn urn, String aspectName, RecordTemplate removed, SystemMetadata removedMetadata) {
    return changeLog(urn, aspectName, ChangeType.DELETE, null, removed, null, removedMetadata);
  }

  public static MCLItem changeLog(
      Urn urn,
      String aspectName,
      ChangeType changeType,
      @Nullable RecordTemplate aspect,
      @Nullable RecordTemplate previous,
      @Nullable SystemMetadata metadata,
      @Nullable SystemMetadata previousMetadata) {
    final MockAspectRetriever empty = new MockAspectRetriever(new HashMap<>());
    empty.setEntityRegistry(REGISTRY);
    return MCLItemImpl.builder()
        .build(
            PegasusUtils.constructMCL(
                null,
                urn.getEntityType(),
                urn,
                changeType,
                aspectName,
                AuditStampUtils.createDefaultAuditStamp(),
                aspect,
                metadata,
                previous,
                previousMetadata),
            empty);
  }

  // ---------------------------------------------------------------------------
  // Running the side effects
  // ---------------------------------------------------------------------------

  /**
   * What the batch writes for the version step: the side effect's own items, then the batch's
   * versionProperties writes that carry an isLatest. The side effect sets a written version's flag
   * on the write itself, so those writes are part of the result; a URN written twice in the result
   * fails {@link #flagWritten}.
   */
  public List<ChangeMCP> versionPropertiesSideEffect(
      OperationFingerprint ctx, RetrieverContext context, List<? extends ChangeMCP> batch) {
    final List<ChangeMCP> results =
        new ArrayList<>(versionPropertiesSideEffectItems(ctx, context, batch));
    for (ChangeMCP item : batch) {
      if (VERSION_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())
          && item.getAspect(VersionProperties.class) != null
          && item.getAspect(VersionProperties.class).hasIsLatest()) {
        results.add(item);
      }
    }
    return results;
  }

  /** Only the items the version step adds to the batch. */
  public List<ChangeMCP> versionPropertiesSideEffectItems(
      OperationFingerprint ctx, RetrieverContext context, List<? extends ChangeMCP> batch) {
    final VersionPropertiesSideEffect sideEffect = new VersionPropertiesSideEffect();
    sideEffect.setConfig(VERSION_PROPERTIES_CONFIG);
    return sideEffect.applyMCPSideEffect(ctx, List.copyOf(batch), context).toList();
  }

  public List<ChangeMCP> lifecycleSideEffect(
      OperationFingerprint ctx, RetrieverContext context, List<? extends ChangeMCP> batch) {
    final LifecycleVersionSideEffect sideEffect = new LifecycleVersionSideEffect();
    sideEffect.setConfig(LIFECYCLE_CONFIG);
    return sideEffect.applyMCPSideEffect(ctx, List.copyOf(batch), context).toList();
  }

  /**
   * Both versioning side effects' post-commit step over {@code changeLogs}, as a commit runs them
   * (filtered by their configs, which list DELETE).
   */
  public List<MCPItem> postCommit(
      OperationFingerprint ctx,
      RetrieverContext context,
      @Nullable com.linkedin.metadata.utils.metrics.MetricUtils metricUtils,
      List<MCLItem> changeLogs) {
    final VersionPropertiesSideEffect versionProperties = new VersionPropertiesSideEffect();
    versionProperties.setConfig(VERSION_PROPERTIES_CONFIG).setMetricUtils(metricUtils);
    final LifecycleVersionSideEffect lifecycle = new LifecycleVersionSideEffect();
    lifecycle.setConfig(LIFECYCLE_CONFIG).setMetricUtils(metricUtils);
    return Stream.concat(
            versionProperties.postApply(ctx, changeLogs, context),
            lifecycle.postApply(ctx, changeLogs, context))
        .collect(Collectors.toList());
  }

  public List<MCPItem> postCommit(List<MCLItem> changeLogs) {
    return postCommit(
        TestOperationContexts.systemContextNoSearchAuthorization(), context(), null, changeLogs);
  }

  /** Both in-transaction side effects over one batch, as the batch runs them. */
  public List<ChangeMCP> bothSideEffects(
      OperationFingerprint ctx, RetrieverContext context, List<? extends ChangeMCP> batch) {
    return Stream.concat(
            versionPropertiesSideEffect(ctx, context, batch).stream(),
            lifecycleSideEffect(ctx, context, batch).stream())
        .toList();
  }

  public List<ChangeMCP> bothSideEffects(List<? extends ChangeMCP> batch) {
    return bothSideEffects(mock(OperationFingerprint.class), context(), batch);
  }

  public List<ChangeMCP> lifecycleSideEffect(List<? extends ChangeMCP> batch) {
    return lifecycleSideEffect(mock(OperationFingerprint.class), context(), batch);
  }

  public List<ChangeMCP> versionPropertiesSideEffect(List<? extends ChangeMCP> batch) {
    return versionPropertiesSideEffect(mock(OperationFingerprint.class), context(), batch);
  }

  // ---------------------------------------------------------------------------
  // Reading results
  // ---------------------------------------------------------------------------

  public static List<? extends MCPItem> setWrites(List<? extends MCPItem> results, Urn set) {
    return results.stream()
        .filter(i -> i.getUrn().equals(set))
        .filter(i -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(i.getAspectName()))
        .toList();
  }

  public static List<? extends MCPItem> versionWrites(List<? extends MCPItem> results, Urn urn) {
    return results.stream()
        .filter(i -> i.getUrn().equals(urn))
        .filter(i -> VERSION_PROPERTIES_ASPECT_NAME.equals(i.getAspectName()))
        .toList();
  }

  /** The isLatest the results write on {@code urn}, or null when they write none. */
  @Nullable
  public static Boolean flagWritten(List<? extends MCPItem> results, Urn urn) {
    final List<? extends MCPItem> writes = versionWrites(results, urn);
    if (writes.isEmpty()) {
      return null;
    }
    if (writes.size() > 1) {
      throw new AssertionError("more than one versionProperties write on " + urn + ": " + writes);
    }
    final VersionProperties written = writes.get(0).getAspect(VersionProperties.class);
    return written.hasIsLatest() ? written.isIsLatest() : null;
  }

  public static String describe(List<? extends MCPItem> results) {
    return results.stream()
        .map(
            i ->
                i.getUrn()
                    + " "
                    + i.getAspectName()
                    + " "
                    + (i.getRecordTemplate() == null ? "-" : i.getRecordTemplate().data()))
        .collect(Collectors.joining("\n"));
  }

  private static AspectPluginConfig config(Class<?> clazz, String aspectName) {
    return AspectPluginConfig.builder()
        .className(clazz.getName())
        .enabled(true)
        .supportedOperations(
            List.of("CREATE", "PATCH", "CREATE_ENTITY", "UPSERT", "RESTATE", "DELETE"))
        .supportedEntityAspectNames(
            List.of(
                AspectPluginConfig.EntityAspectName.builder()
                    .entityName("*")
                    .aspectName(aspectName)
                    .build()))
        .build();
  }
}
