package com.linkedin.metadata.entity.versioning;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.entity.versioning.sideeffects.VersionSetFixture.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.versioning.VersionSetLatestRepair.Outcome;
import com.linkedin.metadata.entity.versioning.VersionSetLatestRepair.Result;
import com.linkedin.metadata.entity.versioning.sideeffects.VersionSetFixture;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

/**
 * The per-set routine of the one-time repair of classic version sets: re-sends of stored
 * versionProperties that the write path's latest rule decides, then a check from storage.
 */
public class VersionSetLatestRepairTest {

  private static final Urn S = versionSet("fix-s");
  private static final Urn S2 = versionSet("fix-s2");
  private static final Urn V1 = dataset("fix-v1");
  private static final Urn V2 = dataset("fix-v2");
  private static final Urn V3 = dataset("fix-v3");
  private static final Urn X = dataset("fix-x");
  private static final Urn H = dataset("fix-head");
  private static final Urn SNAP1 = dataset("fix-snapshot1");
  private static final Urn SNAP2 = dataset("fix-snapshot2");

  private static final String A = "AAAAAAAA";
  private static final String B = "AAAAAAAB";
  private static final String C = "AAAAAAAC";

  /** The writes the repair handed to the entity service, one list per ingest call. */
  private static final class Service {
    final VersionSetFixture fixture;
    final EntityService<?> entityService = mock(EntityService.class);
    final List<List<MCPItem>> calls = new ArrayList<>();

    /**
     * Each write's versionProperties as the repair sent it: the side effect sets the decided flag
     * on the item itself when it commits.
     */
    final Map<MCPItem, VersionProperties> sentAs = new IdentityHashMap<>();

    final OperationContext opContext;

    /**
     * @param commits whether an ingest commits (the side effect decides, its result is stored) or
     *     is dropped, as a write whose precondition failed
     */
    Service(VersionSetFixture fixture, boolean commits) {
      this(fixture, commits, Set.of());
    }

    /**
     * @param invalid members whose re-send a proposal validator rejects (as the duplicate label or
     *     sortId check does)
     */
    Service(VersionSetFixture fixture, boolean commits, Set<Urn> invalid) {
      this.fixture = fixture;
      final EntityRegistry registry = spy(REGISTRY);
      when(registry.getAllAspectPayloadValidators())
          .thenReturn(invalid.isEmpty() ? List.of() : List.of(new RejectUrns(invalid)));
      // Reads always see what is stored now, including the repair's own committed writes.
      final AspectRetriever live =
          mock(
              AspectRetriever.class,
              invocation -> {
                if ("getEntityRegistry".equals(invocation.getMethod().getName())) {
                  return registry;
                }
                try {
                  return invocation
                      .getMethod()
                      .invoke(fixture.aspectRetriever(), invocation.getArguments());
                } catch (InvocationTargetException e) {
                  throw e.getCause();
                }
              });
      final RetrieverContext retrieverContext =
          RetrieverContext.builder()
              .aspectRetriever(live)
              .cachingAspectRetriever(
                  TestOperationContexts.emptyActiveUsersAspectRetriever(() -> REGISTRY))
              .searchRetriever(fixture.searchRetriever())
              .graphRetriever(GraphRetriever.EMPTY)
              .build();
      this.opContext =
          TestOperationContexts.systemContextNoSearchAuthorization(
              () -> REGISTRY, () -> retrieverContext, null);
      when(entityService.ingestProposal(
              any(OperationContext.class), any(AspectsBatch.class), eq(false)))
          .thenAnswer(
              invocation -> {
                final AspectsBatch batch = invocation.getArgument(1);
                final List<MCPItem> items = new ArrayList<>(batch.getMCPItems());
                calls.add(items);
                for (MCPItem item : items) {
                  sentAs.put(item, new VersionProperties(item.getRecordTemplate().data().copy()));
                }
                if (commits) {
                  final List<ChangeMCP> changes =
                      items.stream().map(i -> (ChangeMCP) i).collect(Collectors.toList());
                  final List<ChangeMCP> derived =
                      fixture.versionPropertiesSideEffect(
                          opContext, opContext.getRetrieverContext(), changes);
                  for (MCPItem item : items) {
                    fixture.replace(item.getUrn(), item.getRecordTemplate());
                  }
                  for (ChangeMCP change : derived) {
                    fixture.replace(change.getUrn(), change.getRecordTemplate());
                  }
                }
                return List.of();
              });
    }

    Result repair(int batchSize) {
      return repair(batchSize, 0);
    }

    Result repair(int batchSize, long delayMs) {
      return new VersionSetLatestRepair(entityService, batchSize, delayMs).repair(opContext, S);
    }

    Result repair() {
      return repair(100);
    }

    List<Urn> urnsOfCall(int call) {
      return calls.get(call).stream().map(MCPItem::getUrn).collect(Collectors.toList());
    }

    List<MCPItem> allWrites() {
      return calls.stream().flatMap(List::stream).collect(Collectors.toList());
    }

    VersionProperties storedVersion(Urn urn) {
      final Aspect aspect =
          fixture
              .aspectRetriever()
              .getLatestAspectObject(opContext, urn, VERSION_PROPERTIES_ASPECT_NAME);
      return new VersionProperties(aspect.data());
    }

    VersionSetProperties storedSet(Urn set) {
      final Aspect aspect =
          fixture
              .aspectRetriever()
              .getLatestAspectObject(opContext, set, VERSION_SET_PROPERTIES_ASPECT_NAME);
      return new VersionSetProperties(aspect.data());
    }
  }

  /** A proposal validator that rejects the re-send of the given URNs. */
  private static final class RejectUrns extends AspectPayloadValidator {
    private final Set<Urn> rejected;
    private AspectPluginConfig config =
        AspectPluginConfig.builder()
            .className(RejectUrns.class.getName())
            .enabled(true)
            .supportedOperations(List.of("UPSERT"))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName("*")
                        .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                        .build()))
            .build();

    RejectUrns(Set<Urn> rejected) {
      this.rejected = rejected;
    }

    @Override
    public AspectPluginConfig getConfig() {
      return config;
    }

    @Override
    public RejectUrns setConfig(@Nonnull AspectPluginConfig config) {
      this.config = config;
      return this;
    }

    @Override
    protected Stream<AspectValidationException> validateProposedAspects(
        @Nonnull OperationFingerprint operationContext,
        @Nonnull Collection<? extends BatchItem> mcpItems,
        @Nonnull com.linkedin.metadata.aspect.RetrieverContext retrieverContext) {
      return mcpItems.stream()
          .filter(item -> rejected.contains(item.getUrn()))
          .map(item -> AspectValidationException.forItem(item, "duplicate version label"));
    }

    @Override
    protected Stream<AspectValidationException> validatePreCommitAspects(
        @Nonnull OperationFingerprint operationContext,
        @Nonnull Collection<ChangeMCP> changeMCPs,
        @Nonnull com.linkedin.metadata.aspect.RetrieverContext retrieverContext) {
      return Stream.empty();
    }
  }

  private static void assertResends(Service service) {
    for (MCPItem write : service.allWrites()) {
      assertEquals(write.getAspectName(), VERSION_PROPERTIES_ASPECT_NAME, write.toString());
      final VersionProperties sent = service.sentAs.get(write);
      assertFalse(sent.hasIsLatest(), "a proposal may not carry isLatest: " + write);
      assertFalse(sent.hasIsSnapshot(), "a classic re-send never carries isSnapshot: " + write);
      assertTrue(
          write.getHeader(HTTP_HEADER_IF_VERSION_MATCH).isPresent(),
          "every re-send is conditional: " + write);
      assertEquals(write.getSystemMetadata().getRunId(), VersionSetLatestRepair.RUN_ID);
      final StringMap properties = write.getSystemMetadata().getProperties();
      assertTrue(
          properties == null || !properties.containsKey(APP_SOURCE),
          "the repair claims no system-update privileges: " + write);
    }
  }

  /** U3, U7, U24: the winner first (the rule moves the pointer), then the stale flags. */
  @Test
  public void pointerWrongWritesWinnerFirstThenFlags() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V1).setCustomProperties(new StringMap(Map.of("owner", "team-a"))))
            .stored(V1, version(S, A, true))
            .stored(V2, version(S, B, false), runId("ingest-run").setVersion("7"))
            .indexed(S, V2, V1);
    final Service service = new Service(fixture, true);

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.REPAIRED, String.valueOf(result));
    assertTrue(result.pointerMoved());
    assertEquals(service.calls.size(), 2, service.calls.toString());
    assertEquals(service.urnsOfCall(0), List.of(V2));
    assertEquals(service.urnsOfCall(1), List.of(V1));
    assertResends(service);
    assertEquals(
        service.calls.get(0).get(0).getHeader(HTTP_HEADER_IF_VERSION_MATCH).get(),
        "7",
        "If-Version-Match is the copied row's version");
    assertTrue(
        service.allWrites().stream()
            .noneMatch(w -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(w.getAspectName())),
        "the repair never writes the set itself");

    final VersionSetProperties set = service.storedSet(S);
    assertEquals(set.getLatest(), V2);
    assertEquals(set.getCustomProperties().get("owner"), "team-a");
    assertEquals(service.storedVersion(V2).isIsLatest(), Boolean.TRUE);
    assertEquals(service.storedVersion(V1).isIsLatest(), Boolean.FALSE);
  }

  /** U1: the pointer is right; only the missing flags are written. */
  @Test
  public void flagsOnlyWritesOnePhase() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V3))
            .stored(V1, version(S, A))
            .stored(V2, version(S, B))
            .stored(V3, version(S, C, true))
            .indexed(S, V3, V2, V1);
    final Service service = new Service(fixture, true);

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.REPAIRED, String.valueOf(result));
    assertFalse(result.pointerMoved());
    assertEquals(result.flagsWritten(), 2);
    assertEquals(service.calls.size(), 1, service.calls.toString());
    assertEquals(Set.copyOf(service.urnsOfCall(0)), Set.of(V1, V2));
    assertResends(service);
    assertEquals(service.storedVersion(V1).isIsLatest(), Boolean.FALSE);
    assertEquals(service.storedVersion(V2).isIsLatest(), Boolean.FALSE);
    assertEquals(service.storedVersion(V3).isIsLatest(), Boolean.TRUE);
  }

  /** U11: a healthy set is not written. */
  @Test
  public void healthySetWritesNothing() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, A, false))
            .stored(V2, version(S, B, true))
            .indexed(S, V2, V1);
    final Service service = new Service(fixture, true);

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.HEALTHY, String.valueOf(result));
    verify(service.entityService, never())
        .ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  /** H1: a set with a HEAD is skipped before planning: nothing is searched, read or written. */
  @Test
  public void headSetIsSkipped() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, headSet(H, SNAP1))
            .stored(H, head(S))
            .stored(SNAP1, snapshot(S, "1", A).setIsLatest(true))
            .stored(SNAP2, snapshot(S, "2", B).setIsLatest(false))
            .indexed(S, H, SNAP2, SNAP1);
    final Service service = new Service(fixture, true);

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.HEAD_SKIPPED, String.valueOf(result));
    verify(service.entityService, never())
        .ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    assertEquals(fixture.scrolls(), 0);
    assertTrue(fixture.reads(VERSION_PROPERTIES_ASPECT_NAME).isEmpty());
  }

  /** U23: 250 stale flags in chunks of 100. */
  @Test
  public void memberChunksRespectBatchSize() {
    final VersionSetFixture fixture = new VersionSetFixture();
    final List<Urn> highestFirst = new ArrayList<>();
    for (int i = 250; i >= 0; i--) {
      final Urn member = dataset("fix-chunk-" + i);
      highestFirst.add(member);
      fixture.stored(member, version(S, String.format("S%07d", i), i == 250 ? Boolean.TRUE : null));
    }
    fixture.stored(S, classicSet(highestFirst.get(0))).indexed(S, highestFirst.toArray(Urn[]::new));
    final Service service = new Service(fixture, true);

    final Result result = service.repair(100);

    assertEquals(result.outcome(), Outcome.REPAIRED, String.valueOf(result));
    assertEquals(result.flagsWritten(), 250);
    assertEquals(service.calls.size(), 3, "three chunks");
    assertEquals(service.calls.get(0).size(), 100);
    assertEquals(service.calls.get(1).size(), 100);
    assertEquals(service.calls.get(2).size(), 50);
  }

  /**
   * One rejected version doesn't stop the rest of its set: every other version of its chunk and of
   * the later chunks is still re-sent and fixed; the set fails, naming the rejected version.
   */
  @Test
  public void invalidVersionDoesNotStopTheRestOfTheSet() {
    final VersionSetFixture fixture = new VersionSetFixture();
    final List<Urn> highestFirst = new ArrayList<>();
    for (int i = 6; i >= 0; i--) {
      final Urn member = dataset("fix-invalid-" + i);
      highestFirst.add(member);
      fixture.stored(member, version(S, String.format("S%07d", i), i == 6 ? Boolean.TRUE : null));
    }
    fixture.stored(S, classicSet(highestFirst.get(0))).indexed(S, highestFirst.toArray(Urn[]::new));
    // Six stale flags in chunks of two; the middle chunk holds the rejected version.
    final Urn invalid = highestFirst.get(3);
    final Service service = new Service(fixture, true, Set.of(invalid));

    final Result result = service.repair(2);

    assertEquals(result.outcome(), Outcome.FAILED, String.valueOf(result));
    assertTrue(result.reason().contains(invalid.toString()), result.reason());
    assertEquals(result.flagsWritten(), 5, String.valueOf(result));
    for (Urn member : highestFirst.subList(1, highestFirst.size())) {
      if (!member.equals(invalid)) {
        assertEquals(
            service.storedVersion(member).isIsLatest(), Boolean.FALSE, member + " was fixed");
      }
    }
    assertFalse(service.storedVersion(invalid).hasIsLatest(), "the rejected version is unchanged");
    assertTrue(
        service.allWrites().stream().noneMatch(w -> w.getUrn().equals(invalid)),
        "the rejected version is never handed to the entity service");
  }

  /** A large set is re-sent in chunks with a pause between two chunks, not in one burst. */
  @Test
  public void chunksOfOneSetArePaced() {
    final VersionSetFixture fixture = new VersionSetFixture();
    final List<Urn> highestFirst = new ArrayList<>();
    for (int i = 6; i >= 0; i--) {
      final Urn member = dataset("fix-paced-" + i);
      highestFirst.add(member);
      fixture.stored(member, version(S, String.format("S%07d", i), i == 6 ? Boolean.TRUE : null));
    }
    fixture.stored(S, classicSet(highestFirst.get(0))).indexed(S, highestFirst.toArray(Urn[]::new));
    final Service service = new Service(fixture, true);

    final long start = System.nanoTime();
    final Result result = service.repair(2, 50);
    final long elapsedMs = (System.nanoTime() - start) / 1_000_000;

    assertEquals(result.outcome(), Outcome.REPAIRED, String.valueOf(result));
    assertEquals(service.calls.size(), 3, "three chunks");
    assertTrue(elapsedMs >= 100, "two pauses between three chunks, took " + elapsedMs + "ms");
  }

  @Test
  public void rejectsNegativeDelay() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new VersionSetLatestRepair(mock(EntityService.class), 100, -1));
  }

  /** U15, U16: a write that didn't land (rejected, or lost to a concurrent edit) fails the set. */
  @Test
  public void verifyFailureCountsSetAsFailed() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, A))
            .stored(V2, version(S, B, true))
            .indexed(S, V2, V1);
    final Service service = new Service(fixture, false);

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.FAILED, String.valueOf(result));
    assertEquals(service.calls.size(), 1);
  }

  /** P4-g2: a write the service rejects fails the set; nothing is thrown. */
  @Test
  public void rejectedWriteCountsSetAsFailed() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, A))
            .stored(V2, version(S, B, true))
            .indexed(S, V2, V1);
    final Service service = new Service(fixture, true);
    when(service.entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenThrow(new IllegalStateException("precondition failed"));

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.FAILED, String.valueOf(result));
    assertTrue(result.reason().contains("precondition failed"), result.reason());
  }

  /** U12: a stage that can't be read fails the set; nothing is written or guessed. */
  @Test
  public void failedStageReadCountsSetAsFailed() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, A))
            .stored(V2, version(S, B, true), inStage(UNREADABLE_STAGE))
            .indexed(S, V2, V1);
    final Service service = new Service(fixture, true);

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.FAILED, String.valueOf(result));
    verify(service.entityService, never())
        .ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  /** U19: re-sends carry the repair's run id, not the run that first wrote the version. */
  @Test
  public void writesCarryRepairRunIdNotOriginal() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, A), runId("ingest-run"))
            .stored(V2, version(S, B, true), runId("ingest-run"))
            .indexed(S, V2, V1);
    final Service service = new Service(fixture, true);

    service.repair();

    assertFalse(service.allWrites().isEmpty());
    for (MCPItem write : service.allWrites()) {
      assertEquals(write.getSystemMetadata().getRunId(), VersionSetLatestRepair.RUN_ID);
    }
    assertResends(service);
  }

  /** U20: a classic member wrongly marked as a snapshot is never re-sent; the set fails. */
  @Test
  public void resendNeverCarriesIsSnapshot() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V3))
            .stored(V1, version(S, A))
            .stored(V2, version(S, B).setIsSnapshot(true))
            .stored(V3, version(S, C, true))
            .indexed(S, V3, V2, V1);
    final Service service = new Service(fixture, true);

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.FAILED, String.valueOf(result));
    assertTrue(service.allWrites().stream().noneMatch(w -> w.getUrn().equals(V2)));
    assertResends(service);
    assertEquals(service.storedVersion(V1).isIsLatest(), Boolean.FALSE);
  }

  /** U5, U6: a pointer at another set's latest is moved; that version and its set are untouched. */
  @Test
  public void pointerAtOtherSetsMemberLeavesThatSetAlone() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(X))
            .stored(S2, classicSet(X))
            .stored(X, version(S2, "ZZZZZZZZ", true))
            .stored(V1, version(S, A))
            .stored(V2, version(S, B))
            .indexed(S, X, V2, V1)
            .indexed(S2, X);
    final Service service = new Service(fixture, true);

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.REPAIRED, String.valueOf(result));
    assertEquals(service.storedSet(S).getLatest(), V2);
    assertEquals(service.storedSet(S2).getLatest(), X);
    assertEquals(service.storedVersion(X).isIsLatest(), Boolean.TRUE);
    assertTrue(service.allWrites().stream().noneMatch(w -> w.getUrn().equals(X)));
  }

  /** U9: nothing visible: the pointer names the highest member and nothing is flagged latest. */
  @Test
  public void noVisibleMemberEndsWithNoLatestFlag() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V1))
            .stored(V1, version(S, A, true), new Status().setRemoved(true))
            .stored(V2, version(S, B), new Status().setRemoved(true))
            .indexed(S, V2, V1);
    final Service service = new Service(fixture, true);

    final Result result = service.repair();

    assertEquals(result.outcome(), Outcome.REPAIRED, String.valueOf(result));
    assertEquals(service.storedSet(S).getLatest(), V2);
    assertEquals(service.storedVersion(V1).isIsLatest(), Boolean.FALSE);
    assertEquals(service.storedVersion(V2).isIsLatest(), Boolean.FALSE);
  }

  /** A set whose members are all gone is left as it is. */
  @Test
  public void setWithoutMembersIsEmpty() {
    final Service service = new Service(new VersionSetFixture().stored(S, classicSet(V1)), true);

    assertEquals(service.repair().outcome(), Outcome.EMPTY);
    verify(service.entityService, never())
        .ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  @Test
  public void rejectsNonPositiveBatchSize() {
    expectThrows(
        IllegalArgumentException.class,
        () -> new VersionSetLatestRepair(mock(EntityService.class), 0, 0));
  }
}
