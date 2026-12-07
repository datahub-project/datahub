package com.linkedin.metadata.search.semantic.profile;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.EmbeddingChunkArray;
import com.linkedin.common.EmbeddingModelData;
import com.linkedin.common.EmbeddingModelDataMap;
import com.linkedin.common.SemanticContent;
import com.linkedin.common.SemanticRefreshMarker;
import com.linkedin.common.SemanticSourceToken;
import com.linkedin.common.SemanticSourceTokenMap;
import com.linkedin.common.SemanticVectorState;
import com.linkedin.common.SemanticWorkState;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.patch.template.common.SemanticContentTemplate;
import com.linkedin.metadata.aspect.patch.template.common.SemanticProfileConflictException;
import com.linkedin.metadata.search.semantic.profile.SemanticContentApplyService.Removal;
import com.linkedin.metadata.search.semantic.profile.SemanticProfileEligibility.Excluded;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class SemanticContentApplyServiceTest {

  private static final Urn URN = UrnUtils.getUrn("urn:li:document:one");

  private static final SemanticProfileRegistry REGISTRY =
      registry(new ContentBinding(Map.of("documentInfo", Set.of())));

  @Test
  public void testDropsWhenTheEntityIsMissing() {
    FakeStore store = new FakeStore();
    store.exists = false;

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(1), "hash"),
        ApplyOutcome.DROPPED_ENTITY_MISSING);
  }

  @Test
  public void testAnExternalProfileDropsADifferentHash() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "stored-hash");

    assertEquals(
        new SemanticContentApplyService(
                store, new AlwaysEligible(), registry(ContentBinding.EXTERNAL))
            .applyResult(null, URN, "a", profile(), marker(1), "other-hash"),
        ApplyOutcome.DROPPED_HASH_MISMATCH);
  }

  @Test
  public void testAWatchedProfileIsReembeddedInPlace() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "stored-hash");

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(1), "new-hash"),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertEquals(written.hasContentHash(), false);
    assertTrue(written.isCurrent());
  }

  @Test
  public void testAResultForAnAbsentProfileIsDropped() {
    FakeStore store = new FakeStore();
    store.stored = content("b", "hash-b");

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(1), "hash"),
        ApplyOutcome.DROPPED_HASH_MISMATCH);
    assertEquals(store.attempts, 0);
  }

  @Test
  public void testAProfileWithNoContentHashAcceptsAResult() {
    FakeStore store = new FakeStore();
    SemanticContent stored = content("a", "hash");
    stored.getEmbeddings().get("a").removeContentHash();
    store.stored = stored;

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(1), "new-hash"),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertEquals(written.getVectorState(), SemanticVectorState.READY);
    // A watched profile is freshness-checked by markers, so the server records no payload hash.
    assertEquals(written.hasContentHash(), false);
  }

  @Test
  public void testStateOnlyAcceptsAProfileWithNoContentHash() {
    FakeStore store = new FakeStore();
    SemanticContent stored = content("a", "hash");
    stored.getEmbeddings().get("a").removeContentHash();
    store.stored = stored;

    assertEquals(
        service(store)
            .applyStateOnly(
                null,
                URN,
                "a",
                "model",
                SemanticWorkState.PENDING,
                "queued",
                "new-hash",
                null,
                null),
        ApplyOutcome.ACCEPTED);
    assertEquals(store.stored.getEmbeddings().get("a").getWorkState(), SemanticWorkState.PENDING);
  }

  @Test
  public void testDropsAStaleResult() {
    FakeStore store = new FakeStore();
    SemanticContent content = content("a", "hash");
    content.getEmbeddings().get("a").setRefreshMarker(marker(5));
    store.stored = content;

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(4), "hash"),
        ApplyOutcome.DROPPED_STALE_RESULT);
  }

  @Test
  public void testDropsWhenIneligible() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");
    SemanticContentApplyService service =
        new SemanticContentApplyService(
            store, (context, urn, key, proposed) -> new Excluded("no", "p1"), REGISTRY);

    assertEquals(
        service.applyResult(null, URN, "a", profile(), marker(1), "hash"),
        ApplyOutcome.DROPPED_INELIGIBLE);
  }

  @Test
  public void testAResultForAnUnconfiguredProfileIsDropped() {
    FakeStore store = new FakeStore();
    store.stored = content("retired", "hash");

    assertEquals(
        service(store).applyResult(null, URN, "retired", profile(), marker(1), "hash"),
        ApplyOutcome.DROPPED_UNCONFIGURED);
    assertEquals(store.attempts, 0);
  }

  @Test
  public void testAnUnconfiguredProfileCanStillBeRemoved() {
    FakeStore store = new FakeStore();
    store.stored = content("retired", "hash");

    assertEquals(
        service(store)
            .applyRemoval(
                null,
                URN,
                "retired",
                "model",
                SemanticContentApplyService.Removal.REMOVE_KEY,
                null),
        ApplyOutcome.ACCEPTED);
  }

  @Test
  public void testASiblingWriteDoesNotConflict() {
    FakeStore store = new FakeStore();
    SemanticContent both = content("a", "hash-a");
    both.getEmbeddings().put("b", storedProfile("hash-b"));
    store.stored = both;
    store.beforePatch = stored -> stored.getEmbeddings().get("a").setContentHash("changed-by-a");

    assertEquals(
        service(store).applyResult(null, URN, "b", profile(), marker(1), "hash-b"),
        ApplyOutcome.ACCEPTED);
    assertEquals(store.attempts, 1);
    assertEquals(store.stored.getEmbeddings().get("a").getContentHash(), "changed-by-a");
    assertEquals(store.stored.getEmbeddings().get("b").getVectorState(), SemanticVectorState.READY);
  }

  @Test
  public void testAConflictOnTheSameKeyIsRetriedFromAFreshRead() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");
    store.beforePatch =
        stored -> {
          if (store.attempts == 1) {
            stored.getEmbeddings().get("a").setGeneratedAt(99L);
          }
        };

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(1), "hash"),
        ApplyOutcome.ACCEPTED);
    assertEquals(store.attempts, 2);
    assertEquals(store.stored.getEmbeddings().get("a").getVectorState(), SemanticVectorState.READY);
  }

  @Test
  public void testAContentEditBetweenReadAndWriteIsRetried() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");
    store.beforePatch =
        stored -> {
          if (store.attempts == 1) {
            stored.setRefreshMarker(marker(7));
          }
        };

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(1), "hash"),
        ApplyOutcome.ACCEPTED);
    assertEquals(store.attempts, 2);
    assertFalse(store.stored.getEmbeddings().get("a").isCurrent());
  }

  @Test
  public void testAResultOlderThanABoundSourceIsStoredAsNotCurrent() {
    FakeStore store = new FakeStore();
    SemanticContent content = content("a", "hash");
    content.setRefreshMarker(marker(10));
    store.stored = content;

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(5), "hash"),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertEquals(written.getVectorState(), SemanticVectorState.READY);
    assertFalse(written.isCurrent());
  }

  @Test
  public void testAProfileSharingTheAspectClockIsNotCurrentOnTheNextApply() {
    FakeStore store = new FakeStore();
    SemanticContent content = content("other", "hash");
    content.getEmbeddings().get("other").setCurrent(true);
    content.setRefreshMarker(marker(80));
    store.stored = content;

    assertEquals(
        service(store).applyResult(null, URN, "other", profile(), marker(10), "hash"),
        ApplyOutcome.ACCEPTED);
    assertFalse(store.stored.getEmbeddings().get("other").isCurrent());
  }

  @Test
  public void testAResultClearsALegacySkipMarker() {
    FakeStore store = new FakeStore();
    SemanticContent stored = content("a", "hash");
    stored.setSkipReason("EMPTY_TEXT");
    stored.setSkippedAt(123L);
    store.stored = stored;

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(1), "hash"),
        ApplyOutcome.ACCEPTED);
    assertFalse(store.stored.hasSkipReason());
    assertFalse(store.stored.hasSkippedAt());
    assertEquals(store.stored.getEmbeddings().get("a").getVectorState(), SemanticVectorState.READY);
  }

  @Test
  public void testASkipRemovalLeavesTheLegacyMarker() {
    FakeStore store = new FakeStore();
    SemanticContent stored = content("a", "hash");
    stored.setSkipReason("EMPTY_TEXT");
    stored.setSkippedAt(123L);
    store.stored = stored;

    assertEquals(
        service(store).applyRemoval(null, URN, "a", "model", Removal.SKIP, "EMPTY_TEXT"),
        ApplyOutcome.ACCEPTED);
    assertEquals(store.stored.getSkipReason(), "EMPTY_TEXT");
    assertEquals(store.stored.getSkippedAt(), Long.valueOf(123L));
    assertEquals(
        store.stored.getEmbeddings().get("a").getVectorState(), SemanticVectorState.SKIPPED);
  }

  @Test
  public void testAResultCoveringTheBoundSourcesIsCurrent() {
    FakeStore store = new FakeStore();
    SemanticContent content = content("a", "hash");
    content.setRefreshMarker(marker(10));
    store.stored = content;

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(10), "hash"),
        ApplyOutcome.ACCEPTED);
    assertTrue(store.stored.getEmbeddings().get("a").isCurrent());
  }

  @Test
  public void testAClockOnAnotherPathOfTheSameAspectDoesNotStaleAResult() {
    FakeStore store = new FakeStore();
    SemanticContent content = content("body", "hash");
    SemanticSourceTokenMap titleClock = new SemanticSourceTokenMap();
    titleClock.put("documentInfo#title", token(80L));
    content.setRefreshMarker(new SemanticRefreshMarker().setSources(titleClock));
    store.stored = content;
    SemanticProfileRegistry bodyOnly =
        registry(new ContentBinding(Map.of("documentInfo", Set.of("contents.text"))));
    SemanticSourceTokenMap representedClock = new SemanticSourceTokenMap();
    representedClock.put("documentInfo#title", token(10L));

    assertEquals(
        new SemanticContentApplyService(store, new AlwaysEligible(), bodyOnly)
            .applyResult(
                null,
                URN,
                "body",
                profile(),
                new SemanticRefreshMarker().setSources(representedClock),
                "hash"),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("body");
    assertTrue(written.isCurrent());
    assertFalse(written.getRefreshMarker().getSources().containsKey("documentInfo#title"));
  }

  @Test
  public void testStateOnlyKeepsVectorsStoredByAConcurrentResult() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");
    store.beforePatch =
        stored -> stored.getEmbeddings().get("a").setVectorState(SemanticVectorState.READY);

    assertEquals(
        service(store)
            .applyStateOnly(
                null, URN, "a", "model", SemanticWorkState.PENDING, "queued", "hash", null, null),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertEquals(written.getWorkState(), SemanticWorkState.PENDING);
    assertEquals(written.getStateReason(), "queued");
    assertEquals(written.getVectorState(), SemanticVectorState.READY);
  }

  @Test
  public void testStateOnlyAcceptsAProfileWithNoPolicyVersion() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");

    assertEquals(
        service(store)
            .applyStateOnly(
                null,
                URN,
                "a",
                "model",
                SemanticWorkState.PENDING,
                "queued",
                "hash",
                "policy-1",
                null),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertEquals(written.getWorkState(), SemanticWorkState.PENDING);
    assertFalse(written.hasPolicyVersion());
  }

  @Test
  public void testStateOnlyDropsWhenThePolicyVersionMoved() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");
    store.stored.getEmbeddings().get("a").setPolicyVersion("policy-1");

    assertEquals(
        service(store)
            .applyStateOnly(
                null,
                URN,
                "a",
                "model",
                SemanticWorkState.PENDING,
                "queued",
                "hash",
                "policy-2",
                null),
        ApplyOutcome.DROPPED_STALE_WORK);
    assertEquals(store.stored.getEmbeddings().get("a").getPolicyVersion(), "policy-1");
    assertFalse(store.stored.getEmbeddings().get("a").hasWorkState());
  }

  @Test
  public void testStateOnlyRecordsTheWorkOfAMovedPayloadForAWatchedProfile() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "newer");

    assertEquals(
        service(store)
            .applyStateOnly(
                null, URN, "a", "model", SemanticWorkState.PENDING, "queued", "hash", null, null),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertEquals(written.getWorkState(), SemanticWorkState.PENDING);
    assertEquals(written.getContentHash(), "newer");
  }

  @Test
  public void testStateOnlyDropsWhenTheStoredMarkerIsNewer() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "newer");
    store.stored.getEmbeddings().get("a").setRefreshMarker(marker(5));

    assertEquals(
        service(store)
            .applyStateOnly(
                null,
                URN,
                "a",
                "model",
                SemanticWorkState.PENDING,
                "queued",
                "hash",
                null,
                marker(4)),
        ApplyOutcome.DROPPED_STALE_WORK);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertFalse(written.hasWorkState());
    assertEquals(written.getContentHash(), "newer");
  }

  @Test
  public void testStateOnlyAppliesWhenTheWorkerHoldsTheCurrentMarker() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "newer");
    store.stored.getEmbeddings().get("a").setRefreshMarker(marker(5));

    assertEquals(
        service(store)
            .applyStateOnly(
                null,
                URN,
                "a",
                "model",
                SemanticWorkState.PENDING,
                "queued",
                "hash",
                null,
                marker(5)),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertEquals(written.getWorkState(), SemanticWorkState.PENDING);
    assertEquals(written.getContentHash(), "newer");
  }

  @Test
  public void testStateOnlyDropsAMovedPayloadForAnExternalProfile() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "newer");

    assertEquals(
        new SemanticContentApplyService(
                store, new AlwaysEligible(), registry(ContentBinding.EXTERNAL))
            .applyStateOnly(
                null, URN, "a", "model", SemanticWorkState.PENDING, "queued", "hash", null, null),
        ApplyOutcome.DROPPED_STALE_WORK);
    assertFalse(store.stored.getEmbeddings().get("a").hasWorkState());
  }

  @Test
  public void testStateOnlyDropsAMovedPayloadForAWorkStateThatIsNotNewPayloadWork() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "newer");

    assertEquals(
        service(store)
            .applyStateOnly(
                null, URN, "a", "model", SemanticWorkState.NONE, null, "hash", null, null),
        ApplyOutcome.DROPPED_STALE_WORK);
    assertEquals(store.stored.getEmbeddings().get("a").getContentHash(), "newer");
  }

  @Test
  public void testRemovalDropsAMissingEntity() {
    FakeStore store = new FakeStore();
    store.exists = false;

    assertEquals(
        service(store).applyRemoval(null, URN, "a", "model", Removal.SKIP, "empty"),
        ApplyOutcome.DROPPED_ENTITY_MISSING);
  }

  @Test
  public void testAMissingMarkerEntryDoesNotMakeTheResultStale() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");

    assertEquals(
        service(store).applyResult(null, URN, "a", profile(), marker(5), "hash"),
        ApplyOutcome.ACCEPTED);
    assertTrue(store.stored.getEmbeddings().get("a").isCurrent());
  }

  @Test
  public void testStateOnlyDropsWhenGeneratedAtChangesBeforeTheRetry() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");
    store.stored.getEmbeddings().get("a").setWorkState(SemanticWorkState.NONE);
    store.beforePatch =
        stored -> {
          if (store.attempts == 1) {
            stored.getEmbeddings().get("a").setGeneratedAt(99L);
          }
        };

    assertEquals(
        service(store)
            .applyStateOnly(
                null, URN, "a", "model", SemanticWorkState.PENDING, null, "hash", null, null),
        ApplyOutcome.DROPPED_STALE_WORK);
    assertEquals(store.stored.getEmbeddings().get("a").getWorkState(), SemanticWorkState.NONE);
    assertEquals(store.stored.getEmbeddings().get("a").getGeneratedAt(), Long.valueOf(99L));
    assertEquals(store.attempts, 1);
  }

  @Test
  public void testStateOnlyDropsWhenWorkStateChangesBeforeTheRetry() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");
    store.stored.getEmbeddings().get("a").setWorkState(SemanticWorkState.NONE);
    store.beforePatch =
        stored -> {
          if (store.attempts == 1) {
            stored.getEmbeddings().get("a").setWorkState(SemanticWorkState.QUARANTINED);
          }
        };

    assertEquals(
        service(store)
            .applyStateOnly(
                null, URN, "a", "model", SemanticWorkState.PENDING, null, "hash", null, null),
        ApplyOutcome.DROPPED_STALE_WORK);
    assertEquals(
        store.stored.getEmbeddings().get("a").getWorkState(), SemanticWorkState.QUARANTINED);
    assertEquals(store.attempts, 1);
  }

  @Test
  public void testRemovalClearsResultFields() {
    FakeStore store = new FakeStore();
    SemanticContent content = content("a", "hash");
    content
        .getEmbeddings()
        .get("a")
        .setCurrent(true)
        .setRefreshMarker(marker(3))
        .setWorkState(SemanticWorkState.PENDING)
        .setTextVersion("1.0");
    store.stored = content;

    assertEquals(
        service(store).applyRemoval(null, URN, "a", "model", Removal.EXCLUDE, "policy"),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertEquals(written.getVectorState(), SemanticVectorState.EXCLUDED);
    assertEquals(written.getWorkState(), SemanticWorkState.NONE);
    assertNull(written.isCurrent());
    assertNull(written.getContentHash());
    assertNull(written.getRefreshMarker());
    assertNull(written.getTextVersion());
    assertEquals(written.getTotalChunks(), Integer.valueOf(0));
  }

  @Test
  public void testRemovalWithoutAReasonIsRejected() {
    FakeStore store = new FakeStore();
    store.stored = content("a", "hash");

    assertThrows(
        IllegalArgumentException.class,
        () -> service(store).applyRemoval(null, URN, "a", "model", Removal.SKIP, " "));
    assertEquals(store.attempts, 0);
  }

  @Test
  public void testRemovingAnAbsentKeyDoesNotWrite() {
    FakeStore store = new FakeStore();
    store.stored = content("b", "hash-b");

    assertEquals(
        service(store).applyRemoval(null, URN, "a", "model", Removal.REMOVE_KEY, null),
        ApplyOutcome.ACCEPTED);
    assertEquals(store.attempts, 0);
    assertFalse(store.stored.getEmbeddings().containsKey("a"));
  }

  @Test
  public void testRemovalOfAMissingKeyWritesACompleteProfile() {
    FakeStore store = new FakeStore();
    store.stored = content("b", "hash-b");

    assertEquals(
        service(store).applyRemoval(null, URN, "a", "embed-model", Removal.SKIP, "EMPTY_TEXT"),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertEquals(written.getModelVersion(), "embed-model");
    assertEquals(written.getVectorState(), SemanticVectorState.SKIPPED);
    assertEquals(written.getStateReason(), "EMPTY_TEXT");
    assertEquals(store.stored.getEmbeddings().get("b").getContentHash(), "hash-b");
  }

  @Test
  public void testStateOnlyOfAMissingKeyWritesACompleteProfile() {
    FakeStore store = new FakeStore();
    store.stored = content("b", "hash-b");

    assertEquals(
        service(store)
            .applyStateOnly(
                null,
                URN,
                "a",
                "embed-model",
                SemanticWorkState.PENDING,
                "queued",
                null,
                "policy",
                null),
        ApplyOutcome.ACCEPTED);
    EmbeddingModelData written = store.stored.getEmbeddings().get("a");
    assertNotNull(written);
    assertEquals(written.getModelVersion(), "embed-model");
    assertEquals(written.getWorkState(), SemanticWorkState.PENDING);
    assertEquals(written.getPolicyVersion(), "policy");
  }

  private static SemanticContentApplyService service(FakeStore store) {
    return new SemanticContentApplyService(store, new AlwaysEligible(), REGISTRY);
  }

  private static EmbeddingModelData profile() {
    return new EmbeddingModelData()
        .setModelVersion("model")
        .setGeneratedAt(1L)
        .setTotalChunks(0)
        .setChunks(new EmbeddingChunkArray())
        .setContentHash("hash");
  }

  private static EmbeddingModelData storedProfile(String hash) {
    return profile().setContentHash(hash);
  }

  private static SemanticContent content(String key, String hash) {
    EmbeddingModelDataMap embeddings = new EmbeddingModelDataMap();
    embeddings.put(key, storedProfile(hash));
    return new SemanticContent().setEmbeddings(embeddings);
  }

  private static SemanticRefreshMarker marker(long time) {
    SemanticSourceTokenMap sources = new SemanticSourceTokenMap();
    sources.put("documentInfo", token(time));
    return new SemanticRefreshMarker().setSources(sources);
  }

  private static SemanticSourceToken token(long createdTime) {
    return new SemanticSourceToken().setCreatedTime(createdTime).setVersion(1L);
  }

  private static SemanticProfileRegistry registry(@Nonnull ContentBinding binding) {
    return new SemanticProfileRegistry() {
      @Override
      public boolean generationEnabled() {
        return true;
      }

      @Override
      public boolean isServiceProfile(@Nonnull String entityType, @Nonnull String profileKey) {
        return true;
      }

      @Override
      public boolean isConfigured(@Nonnull String entityType, @Nonnull String profileKey) {
        return !"retired".equals(profileKey);
      }

      @Nonnull
      @Override
      public ContentBinding bindingFor(@Nonnull String entityType, @Nonnull String profileKey) {
        return binding;
      }
    };
  }

  /** Applies patches through {@link SemanticContentTemplate}, so preconditions are evaluated. */
  private static final class FakeStore implements SemanticContentStore {
    private static final SemanticContentTemplate TEMPLATE = new SemanticContentTemplate();

    private boolean exists = true;
    private SemanticContent stored;
    private int attempts;
    private Consumer<SemanticContent> beforePatch = stored -> {};
    private final List<MetadataChangeProposal> patches = new ArrayList<>();

    @Override
    public boolean exists(@Nonnull OperationContext context, @Nonnull Urn urn) {
      return exists;
    }

    @Nullable
    @Override
    public SemanticContent get(@Nonnull OperationContext context, @Nonnull Urn urn) {
      try {
        return stored == null ? null : stored.copy();
      } catch (CloneNotSupportedException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public boolean patch(
        @Nonnull OperationContext context,
        @Nonnull Urn urn,
        @Nonnull MetadataChangeProposal patch) {
      attempts++;
      if (stored == null) {
        stored = TEMPLATE.getDefault();
      }
      beforePatch.accept(stored);
      String body = new String(patch.getAspect().getValue().copyBytes(), StandardCharsets.UTF_8);
      JsonPatch jsonPatch = Json.createPatch(Json.createReader(new StringReader(body)).readArray());
      try {
        stored = TEMPLATE.applyPatch(stored, jsonPatch);
      } catch (SemanticProfileConflictException e) {
        return false;
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
      patches.add(patch);
      return true;
    }
  }
}
