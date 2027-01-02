package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.entity.versioning.sideeffects.VersionSetFixture.*;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotMarkerMutator;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The latest rule every versionProperties write applies: the highest visible version that is not
 * HEAD, decided once per set per batch, with an explicit isLatest on every written version.
 */
public class VersionSetLatestRuleTest {

  private static final Urn S = versionSet("rule-s");
  private static final Urn T = versionSet("rule-t");
  private static final Urn V0 = dataset("v0");
  private static final Urn V1 = dataset("v1");
  private static final Urn V2 = dataset("v2");
  private static final Urn V3 = dataset("v3");
  private static final Urn X = dataset("x");
  private static final Urn TW = dataset("t-latest");
  private static final Urn P = dataset("published");
  private static final Urn A = dataset("draft");
  private static final Urn B = dataset("older");
  private static final Urn H = dataset("head");
  private static final Urn S1 = dataset("snapshot1");
  private static final Urn S2 = dataset("snapshot2");
  private static final Urn S3 = dataset("snapshot3");

  private record Scenario(VersionSetFixture fixture, List<ChangeItemImpl> batch) {
    List<ChangeMCP> run() {
      return fixture.bothSideEffects(batch);
    }
  }

  // ---------------------------------------------------------------------------
  // Scenarios (also replayed by the flag-parity test)
  // ---------------------------------------------------------------------------

  /** U1: v0 is linked below the latest v2. */
  private static Scenario linkBelowLatest() {
    return new Scenario(
        new VersionSetFixture().stored(S, classicSet(V2)).stored(V2, version(S, "b", true)),
        List.of(versionWrite(V0, version(S, "a"))));
  }

  /** U2: the latest v2 is re-sent unchanged. */
  private static Scenario resendOfTheLatest() {
    return new Scenario(
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, "a", false))
            .stored(V2, version(S, "b", true)),
        List.of(versionWrite(V2, version(S, "b"), version(S, "b", true))));
  }

  /** U4: the latest v3 is re-sent with a sortId below v2. */
  private static Scenario latestSortIdLowered() {
    return new Scenario(
        new VersionSetFixture()
            .stored(S, classicSet(V3))
            .stored(V3, version(S, "c", true))
            .stored(V2, version(S, "b", false))
            .indexed(S, V3, V2),
        List.of(versionWrite(V3, version(S, "0"), version(S, "c", true))));
  }

  /** U5: the latest v2 of S is re-linked to T. */
  private static Scenario latestMovesAway() {
    return new Scenario(
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V2, version(S, "b", true))
            .stored(V1, version(S, "a", false))
            .stored(T, classicSet(TW))
            .stored(TW, version(T, "m", true))
            .indexed(S, V2, V1)
            .indexed(T, TW),
        List.of(versionWrite(V2, version(T, "b"), version(S, "b", true))));
  }

  /** U7: S's latest names X, which now belongs to T. */
  private static Scenario pointerAtANonMember() {
    return new Scenario(
        new VersionSetFixture()
            .stored(S, classicSet(X))
            .stored(X, version(T, "x", true))
            .stored(T, classicSet(X))
            .stored(V1, version(S, "a", false))
            .stored(V2, version(S, "b", false))
            .indexed(S, X, V2, V1),
        List.of(versionWrite(V1, version(S, "a"), version(S, "a", false))));
  }

  /** U18: v1, v2 and v3 are linked together into a set that doesn't exist yet. */
  private static Scenario newSetInOneBatch() {
    return new Scenario(
        new VersionSetFixture(),
        List.of(
            versionWrite(V1, version(S, "a")),
            versionWrite(V2, version(S, "b")),
            versionWrite(V3, version(S, "c"))));
  }

  /** U20: one batch creates v2 in a hidden stage and links it. */
  private static Scenario draftCreatedInTheSameBatch() {
    return new Scenario(
        new VersionSetFixture().stored(S, classicSet(V1)).stored(V1, version(S, "a", true)),
        List.of(statusWrite(V2, hidden(), null), versionWrite(V2, version(S, "b"))));
  }

  /** U23: one batch publishes the newer draft A and re-sends the older B. */
  private static Scenario publishDraftWhileResendingAnother() {
    return new Scenario(
        new VersionSetFixture()
            .stored(S, classicSet(P))
            .stored(P, version(S, "b", true))
            .stored(A, version(S, "c", false), hidden())
            .stored(B, version(S, "a", false))
            .indexed(S, A, P, B),
        List.of(
            statusWrite(A, new Status(), hidden()),
            versionWrite(B, version(S, "a"), version(S, "a", false))));
  }

  // ---------------------------------------------------------------------------
  // Problem scenarios (U)
  // ---------------------------------------------------------------------------

  @Test
  public void testLinkBelowLatestIsWrittenNotLatest() {
    final Scenario scenario = linkBelowLatest();
    final List<ChangeMCP> results = scenario.run();

    assertEquals(results.size(), 1, describe(results));
    assertEquals(flagWritten(results, V0), Boolean.FALSE);
    assertTrue(setWrites(results, S).isEmpty());
    assertSame(
        results.get(0), scenario.batch().get(0), "the flag is set on the incoming write itself");
  }

  @Test
  public void testResendOfTheLatestKeepsAnExplicitFlag() {
    final Scenario scenario = resendOfTheLatest();
    final List<ChangeMCP> results = scenario.run();

    assertEquals(results.size(), 1, describe(results));
    assertEquals(flagWritten(results, V2), Boolean.TRUE);
    assertEquals(scenario.fixture().scrolls(), 0, "the fast path never searches");
  }

  @Test
  public void testResendOfEveryMemberWritesExplicitFlagsWithoutSearch() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V3))
            .stored(V1, version(S, "a"))
            .stored(V2, version(S, "b"))
            .stored(V3, version(S, "c", true));
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(
                versionWrite(V1, version(S, "a"), version(S, "a")),
                versionWrite(V2, version(S, "b"), version(S, "b")),
                versionWrite(V3, version(S, "c"), version(S, "c", true))));

    assertEquals(flagWritten(results, V3), Boolean.TRUE);
    assertEquals(flagWritten(results, V2), Boolean.FALSE);
    assertEquals(flagWritten(results, V1), Boolean.FALSE);
    assertTrue(setWrites(results, S).isEmpty());
    assertEquals(fixture.scrolls(), 0);
  }

  @Test
  public void testLoweringTheLatestsSortIdHandsLatestToTheNextMember() {
    final List<ChangeMCP> results = latestSortIdLowered().run();

    assertSetLatest(results, S, V2);
    assertEquals(flagWritten(results, V2), Boolean.TRUE);
    assertEquals(
        versionWrites(results, V2).get(0).getAspect(VersionProperties.class).getSortId(),
        "b",
        "the promoted member is written from its stored aspect");
    assertEquals(flagWritten(results, V3), Boolean.FALSE);
  }

  @Test
  public void testMemberMovingAwayHandsItsOldSetToTheNextMember() {
    final List<ChangeMCP> results = latestMovesAway().run();

    assertSetLatest(results, S, V1);
    assertEquals(flagWritten(results, V1), Boolean.TRUE);
    assertTrue(setWrites(results, T).isEmpty(), "T keeps its higher latest");
    assertEquals(flagWritten(results, V2), Boolean.FALSE, "v2 is decided by T, below TW");
  }

  @Test
  public void testMemberLeavingASetItWasNotLatestOfChangesNothingThere() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V2, version(S, "b", true))
            .stored(V1, version(S, "a", false))
            .stored(T, classicSet(TW))
            .stored(TW, version(T, "m", true))
            .indexed(S, V2, V1);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(List.of(versionWrite(V1, version(T, "a"), version(S, "a", false))));

    assertTrue(setWrites(results, S).isEmpty());
    assertTrue(versionWrites(results, V2).isEmpty());
    assertEquals(fixture.scrolls(), 0, "S is not searched");
  }

  @Test
  public void testPointerAtANonMemberIsRepairedFromTheIndex() {
    final List<ChangeMCP> results = pointerAtANonMember().run();

    assertSetLatest(results, S, V2);
    assertEquals(flagWritten(results, V2), Boolean.TRUE);
    assertEquals(flagWritten(results, V1), Boolean.FALSE);
    assertTrue(versionWrites(results, X).isEmpty(), "X belongs to T and is not touched");
  }

  @Test
  public void testPointerWithoutVersionPropertiesIsRepairedFromTheIndex() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(X))
            .stored(V1, version(S, "a", false))
            .stored(V2, version(S, "b", false))
            .indexed(S, V2, V1);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(List.of(versionWrite(V1, version(S, "a"))));

    assertSetLatest(results, S, V2);
    assertEquals(flagWritten(results, V2), Boolean.TRUE);
    assertEquals(flagWritten(results, V1), Boolean.FALSE);
  }

  @Test
  public void testHiddenPointerIsReplacedByTheFirstVisibleMember() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V3))
            .stored(V3, version(S, "c", true), hidden())
            .stored(V2, version(S, "b", false))
            .stored(V1, version(S, "a", false))
            .indexed(S, V3, V2, V1);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(List.of(versionWrite(V1, version(S, "a"))));

    assertSetLatest(results, S, V2);
    assertEquals(flagWritten(results, V2), Boolean.TRUE);
    assertEquals(flagWritten(results, V3), Boolean.FALSE);
    assertEquals(flagWritten(results, V1), Boolean.FALSE);
  }

  @Test
  public void testSetLeftWithNoOtherMemberKeepsItsPointer() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V1))
            .stored(V1, version(S, "a", true))
            .stored(T, classicSet(TW))
            .stored(TW, version(T, "m", true))
            .indexed(S, V1);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(List.of(versionWrite(V1, version(T, "a"), version(S, "a", true))));

    assertTrue(setWrites(results, S).isEmpty(), "only an unlink deletes a set");
  }

  @Test
  public void testFailedStageLookupFailsTheWrite() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V1))
            .stored(V1, version(S, "a", true))
            .stored(V2, inStage(UNREADABLE_STAGE));

    assertThrows(
        RuntimeException.class,
        () -> fixture.versionPropertiesSideEffect(List.of(versionWrite(V2, version(S, "b")))));
  }

  @Test
  public void testStageWithoutSettingsCountsAsVisible() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V1))
            .stored(V1, version(S, "a", true))
            .stored(V2, inStage(STAGE_WITHOUT_SETTINGS));
    final List<ChangeMCP> results =
        fixture.bothSideEffects(List.of(versionWrite(V2, version(S, "b"))));

    assertSetLatest(results, S, V2);
    assertEquals(flagWritten(results, V2), Boolean.TRUE);
    assertEquals(flagWritten(results, V1), Boolean.FALSE);
  }

  @Test
  public void testMembersLinkedTogetherCreateTheSetOnceAndOnlyTheHighestIsLatest() {
    final List<ChangeMCP> results = newSetInOneBatch().run();

    assertEquals(
        results.stream().filter(i -> VERSION_SET_KEY_ASPECT_NAME.equals(i.getAspectName())).count(),
        1L);
    assertSetLatest(results, S, V3);
    assertTrue(
        ((ChangeMCP) setWrites(results, S).get(0))
            .getHeader(HTTP_HEADER_IF_VERSION_MATCH)
            .isEmpty(),
        "a classic set is created without a precondition");
    assertEquals(flagWritten(results, V3), Boolean.TRUE);
    assertEquals(flagWritten(results, V2), Boolean.FALSE);
    assertEquals(flagWritten(results, V1), Boolean.FALSE);
  }

  @Test
  public void testMembersLinkedTogetherIntoAnExistingSetDecideOnce() {
    final VersionSetFixture fixture =
        new VersionSetFixture().stored(S, classicSet(V1)).stored(V1, version(S, "a", true));
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(versionWrite(V2, version(S, "b")), versionWrite(V3, version(S, "c"))));

    assertSetLatest(results, S, V3);
    assertEquals(flagWritten(results, V1), Boolean.FALSE);
    assertEquals(flagWritten(results, V2), Boolean.FALSE);
    assertEquals(flagWritten(results, V3), Boolean.TRUE);
  }

  @Test
  public void testDraftCreatedInTheSameBatchIsNotLatest() {
    final List<ChangeMCP> results = draftCreatedInTheSameBatch().run();

    assertTrue(setWrites(results, S).isEmpty(), describe(results));
    assertEquals(flagWritten(results, V2), Boolean.FALSE);
    assertTrue(versionWrites(results, V1).isEmpty());
  }

  @Test
  public void testNewSetWhoseOnlyMemberIsADraftPointsAtItUnflagged() {
    final VersionSetFixture fixture = new VersionSetFixture();
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(statusWrite(V1, hidden(), null), versionWrite(V1, version(S, "a"))));

    assertSetLatest(results, S, V1);
    assertEquals(flagWritten(results, V1), Boolean.FALSE, "a draft stays hidden");
  }

  @Test
  public void testStatusAndVersionWritesForOneSetPickOneLatest() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V2, version(S, "b", true))
            .stored(V1, version(S, "a", false))
            .indexed(S, V2, V1);
    final List<ChangeItemImpl> batch =
        List.of(statusWrite(V2, hidden(), null), versionWrite(V3, version(S, "c")));
    final RetrieverContext context = fixture.context();
    final OperationFingerprint ctx = mock(OperationFingerprint.class);

    assertTrue(
        fixture.lifecycleSideEffect(ctx, context, batch).isEmpty(),
        "the lifecycle step leaves a set the version step decides alone");
    final List<ChangeMCP> results = fixture.bothSideEffects(ctx, context, batch);
    assertSetLatest(results, S, V3);
    assertEquals(flagWritten(results, V3), Boolean.TRUE);
    assertEquals(flagWritten(results, V2), Boolean.FALSE);
    assertTrue(versionWrites(results, V1).isEmpty());
  }

  @Test
  public void testStatusOnlyMemberInAMixedBatchIsACandidate() {
    final List<ChangeMCP> results = publishDraftWhileResendingAnother().run();

    assertSetLatest(results, S, A);
    assertEquals(flagWritten(results, A), Boolean.TRUE);
    assertEquals(
        versionWrites(results, A).get(0).getAspect(VersionProperties.class).getSortId(),
        "c",
        "A is written from its stored aspect");
    assertEquals(flagWritten(results, P), Boolean.FALSE);
    assertEquals(flagWritten(results, B), Boolean.FALSE);
  }

  @Test
  public void testStatusOnlyLatestHiddenInAMixedBatchIsReplaced() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(A))
            .stored(A, version(S, "c", true))
            .stored(P, version(S, "b"))
            .stored(B, version(S, "a"))
            .indexed(S, A, P, B);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(statusWrite(A, hidden(), null), versionWrite(B, version(S, "a"))));

    assertSetLatest(results, S, P);
    assertEquals(flagWritten(results, P), Boolean.TRUE);
    assertEquals(flagWritten(results, A), Boolean.FALSE);
    assertEquals(flagWritten(results, B), Boolean.FALSE);
  }

  @Test
  public void testUnchangedResendEmitsOneFlagWritePerMember() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V2, version(S, "b", true))
            .stored(V1, version(S, "a", false));
    final List<ChangeMCP> results =
        fixture.bothSideEffects(List.of(versionWrite(V1, version(S, "a"), version(S, "a", false))));

    assertEquals(results.size(), 1, describe(results));
    assertEquals(
        results.get(0).getAspect(VersionProperties.class),
        version(S, "a", false),
        "the write itself equals the stored aspect, so persisting it is a no-op");
  }

  // ---------------------------------------------------------------------------
  // Sets with a HEAD (H)
  // ---------------------------------------------------------------------------

  @Test
  public void testSeveralSnapshotsInOneBatchAdvanceTheHeadSetOnce() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, headSet(H, S1))
            .stored(H, head(S))
            .stored(S1, snapshot(S, "1", "AAAAAAAA").setIsLatest(true));
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(
                versionWrite(S2, snapshot(S, "2", "AAAAAAAB"), null, markedFor(S2)),
                versionWrite(S3, snapshot(S, "3", "AAAAAAAC"), null, markedFor(S3))));

    assertEquals(setWrites(results, S).size(), 1, describe(results));
    final ChangeMCP setWrite = (ChangeMCP) setWrites(results, S).get(0);
    final VersionSetProperties written = setWrite.getAspect(VersionSetProperties.class);
    assertEquals(written.getLatest(), S3);
    assertEquals(written.getHead(), H);
    assertEquals(written.getUrnKeyField(), "name");
    assertEquals(written.getLastServerLabel(), Long.valueOf(3L));
    assertEquals(setWrite.getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null), "1");
    assertFalse(VersionSnapshotMarker.hasMarker(setWrite.getSystemMetadata()));

    assertEquals(flagWritten(results, S3), Boolean.TRUE);
    assertEquals(flagWritten(results, S2), Boolean.FALSE);
    assertEquals(flagWritten(results, S1), Boolean.FALSE);
    assertMarkedFor(results, S1);
    assertMarkedFor(results, S2);
    assertMarkedFor(results, S3);
    assertTrue(versionWrites(results, H).isEmpty());
  }

  @Test
  public void testHeadIsNeverACandidateEvenWhenTheIndexRanksItFirst() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, headSet(H, S2))
            .stored(H, head(S))
            .stored(S2, snapshot(S, "2", "AAAAAAAB").setIsLatest(true), hidden())
            .stored(S1, snapshot(S, "1", "AAAAAAAA").setIsLatest(false))
            .indexed(S, H, S2, S1);
    final OperationFingerprint snapshotService =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            snapshotService,
            fixture.context(),
            List.of(
                versionWrite(
                    S1,
                    snapshot(S, "1", "AAAAAAAA"),
                    snapshot(S, "1", "AAAAAAAA").setIsLatest(false),
                    markedFor(S1))));

    assertSetLatest(results, S, S1);
    assertTrue(
        ((ChangeMCP) setWrites(results, S).get(0))
            .getHeader(HTTP_HEADER_IF_VERSION_MATCH)
            .isPresent());
    assertEquals(flagWritten(results, S1), Boolean.TRUE);
    assertEquals(flagWritten(results, S2), Boolean.FALSE);
    assertMarkedFor(results, S2);
    assertTrue(versionWrites(results, H).isEmpty());
  }

  @Test
  public void testHeadIsNeverACandidateWhenTheLatestSnapshotIsHidden() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, headSet(H, S2))
            .stored(H, head(S))
            .stored(S2, snapshot(S, "2", "AAAAAAAB").setIsLatest(true))
            .stored(S1, snapshot(S, "1", "AAAAAAAA").setIsLatest(false))
            .indexed(S, H, S2, S1);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(List.of(statusWrite(S2, hidden(), null)));

    assertSetLatest(results, S, S1);
    assertEquals(flagWritten(results, S1), Boolean.TRUE);
    assertEquals(flagWritten(results, S2), Boolean.FALSE);
    assertTrue(versionWrites(results, H).isEmpty());
  }

  @Test
  public void testHeadSetWithNoVisibleSnapshotKeepsThePointer() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, headSet(H, S1))
            .stored(H, head(S))
            .stored(S1, snapshot(S, "1", "AAAAAAAA").setIsLatest(true))
            .indexed(S, H, S1);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(
                statusWrite(S1, hidden(), null),
                statusWrite(S2, hidden(), null),
                versionWrite(S2, snapshot(S, "2", "AAAAAAAB"), null, markedFor(S2))));

    assertTrue(setWrites(results, S).isEmpty(), describe(results));
    assertEquals(flagWritten(results, S1), Boolean.FALSE);
    assertEquals(flagWritten(results, S2), Boolean.FALSE);
    assertTrue(versionWrites(results, H).isEmpty(), "HEAD's isLatest is never written");
  }

  @Test
  public void testHeadVersionPropertiesWriteInABatchIsLeftAlone() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, headSet(H, S1))
            .stored(H, head(S))
            .stored(S1, snapshot(S, "1", "AAAAAAAA").setIsLatest(true));
    final ChangeItemImpl headWrite = versionWrite(H, head(S), head(S));
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(
                headWrite, versionWrite(S2, snapshot(S, "2", "AAAAAAAB"), null, markedFor(S2))));

    assertTrue(versionWrites(results, H).isEmpty());
    assertFalse(headWrite.getAspect(VersionProperties.class).hasIsLatest());
    assertSetLatest(results, S, S2);
  }

  @Test
  public void testHeadWriteAndSnapshotStageChangeInOneBatchStillMoveLatest() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, headSet(H, S2))
            .stored(H, head(S))
            .stored(S2, snapshot(S, "2", "AAAAAAAB").setIsLatest(true))
            .stored(S1, snapshot(S, "1", "AAAAAAAA").setIsLatest(false))
            .indexed(S, H, S2, S1);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(versionWrite(H, head(S), head(S)), statusWrite(S2, hidden(), null)));

    assertSetLatest(results, S, S1);
    assertEquals(flagWritten(results, S1), Boolean.TRUE);
    assertEquals(flagWritten(results, S2), Boolean.FALSE);
    assertMarkedFor(results, S1);
    assertMarkedFor(results, S2);
    assertTrue(versionWrites(results, H).isEmpty());
  }

  @Test
  public void testSeveralFirstSnapshotsCreateTheHeadSetOnceCreateOnly() {
    final VersionSetFixture fixture = new VersionSetFixture();
    final OperationFingerprint snapshotService =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            snapshotService,
            fixture.context(),
            List.of(
                versionWrite(H, head(S)),
                versionWrite(S1, snapshot(S, "1", "AAAAAAAA"), null, firstSnapshotOf(S1, H)),
                versionWrite(S2, snapshot(S, "2", "AAAAAAAB"), null, firstSnapshotOf(S2, H))));

    assertEquals(
        results.stream().filter(i -> VERSION_SET_KEY_ASPECT_NAME.equals(i.getAspectName())).count(),
        1L);
    assertSetLatest(results, S, S2);
    final ChangeMCP setWrite = (ChangeMCP) setWrites(results, S).get(0);
    assertEquals(setWrite.getAspect(VersionSetProperties.class).getHead(), H);
    assertEquals(
        setWrite.getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null),
        ConditionalWriteValidator.UNVERSIONED_ASPECT_VERSION);
    assertEquals(flagWritten(results, S1), Boolean.FALSE);
    assertEquals(flagWritten(results, S2), Boolean.TRUE);
    assertTrue(versionWrites(results, H).isEmpty());
  }

  // ---------------------------------------------------------------------------
  // One write per version: the flag is decided on the write itself
  // ---------------------------------------------------------------------------

  @Test
  public void testTheWrittenVersionCarriesItsFlagWithoutASecondWrite() {
    final Scenario scenario = linkBelowLatest();
    final ChangeItemImpl trigger = scenario.batch().get(0);
    final RetrieverContext context = scenario.fixture().context();
    final OperationFingerprint ctx = mock(OperationFingerprint.class);

    final List<ChangeMCP> added =
        scenario.fixture().versionPropertiesSideEffectItems(ctx, context, scenario.batch());

    assertTrue(versionWrites(added, V0).isEmpty(), "no second write for v0:\n" + describe(added));
    assertEquals(trigger.getAspect(VersionProperties.class).isIsLatest(), Boolean.FALSE);

    // A retry runs the side effect again on the same item: same flag, still one write.
    final List<ChangeMCP> retried =
        scenario.fixture().versionPropertiesSideEffectItems(ctx, context, scenario.batch());
    assertTrue(versionWrites(retried, V0).isEmpty(), describe(retried));
    assertEquals(trigger.getAspect(VersionProperties.class).isIsLatest(), Boolean.FALSE);
  }

  @Test
  public void testANewSetFlagsItsMembersOnTheirOwnWrites() {
    final Scenario scenario = newSetInOneBatch();
    final List<ChangeMCP> added =
        scenario
            .fixture()
            .versionPropertiesSideEffectItems(
                mock(OperationFingerprint.class), scenario.fixture().context(), scenario.batch());

    assertTrue(
        added.stream().noneMatch(i -> VERSION_PROPERTIES_ASPECT_NAME.equals(i.getAspectName())),
        describe(added));
    assertEquals(
        scenario.batch().get(0).getAspect(VersionProperties.class).isIsLatest(), Boolean.FALSE);
    assertEquals(
        scenario.batch().get(1).getAspect(VersionProperties.class).isIsLatest(), Boolean.FALSE);
    assertEquals(
        scenario.batch().get(2).getAspect(VersionProperties.class).isIsLatest(), Boolean.TRUE);
  }

  // ---------------------------------------------------------------------------
  // Cost: status writes of other entities, large sets
  // ---------------------------------------------------------------------------

  private static final Urn D1 = dataset("unversioned-1");
  private static final Urn D2 = dataset("unversioned-2");
  private static final Urn D3 = dataset("unversioned-3");

  @Test
  public void testUnchangedStatusesInABatchWithAVersionWriteReadNoVersionProperties() {
    final VersionSetFixture fixture =
        new VersionSetFixture().stored(S, classicSet(V2)).stored(V2, version(S, "b", true));
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(
                versionWrite(V1, version(S, "a")),
                statusWrite(D1, new Status(), new Status()),
                statusWrite(D2, new Status().setRemoved(false), new Status()),
                statusWrite(D3, new Status(), new Status().setRemoved(false))));

    assertEquals(flagWritten(results, V1), Boolean.FALSE);
    final List<Urn> read = fixture.reads(VERSION_PROPERTIES_ASPECT_NAME);
    assertFalse(read.contains(D1), "read " + read);
    assertFalse(read.contains(D2), "read " + read);
    assertFalse(read.contains(D3), "read " + read);
  }

  @Test
  public void testStatusHidingAnotherEntityReadsNoVersionProperties() {
    // A member that becomes hidden only matters when it is the pointer, which is read anyway.
    final VersionSetFixture fixture =
        new VersionSetFixture().stored(S, classicSet(V2)).stored(V2, version(S, "b", true));
    final List<ChangeMCP> results =
        fixture.versionPropertiesSideEffect(
            List.of(
                versionWrite(V1, version(S, "a")),
                statusWrite(D1, hidden(), new Status()),
                statusWrite(D2, new Status().setRemoved(true), new Status())));

    assertEquals(flagWritten(results, V1), Boolean.FALSE);
    final List<Urn> read = fixture.reads(VERSION_PROPERTIES_ASPECT_NAME);
    assertFalse(read.contains(D1), "read " + read);
    assertFalse(read.contains(D2), "read " + read);
  }

  @Test
  public void testStatusOfAnotherEntityTypeReadsNoVersionProperties() {
    final Urn chart = com.linkedin.common.urn.UrnUtils.getUrn("urn:li:chart:(looker,c1)");
    final VersionSetFixture fixture =
        new VersionSetFixture().stored(S, classicSet(V2)).stored(V2, version(S, "b", true));
    fixture.versionPropertiesSideEffect(
        List.of(versionWrite(V1, version(S, "a")), statusWrite(chart, new Status(), hidden())));

    assertFalse(fixture.reads(VERSION_PROPERTIES_ASPECT_NAME).contains(chart));
  }

  @Test
  public void testABatchWithoutStatusWritesReadsNoSetInTheLifecycleStep() {
    final VersionSetFixture fixture =
        new VersionSetFixture().stored(S, classicSet(V2)).stored(V2, version(S, "b", true));
    fixture.lifecycleSideEffect(
        mock(OperationFingerprint.class),
        fixture.context(),
        List.of(versionWrite(V1, version(S, "a"))));

    assertTrue(
        fixture.reads(VERSION_SET_PROPERTIES_ASPECT_NAME).isEmpty(),
        "read " + fixture.reads(VERSION_SET_PROPERTIES_ASPECT_NAME));
  }

  private static final int LARGE_SET = 250;

  /**
   * 250 members of S, m000 (lowest) to m249, indexed highest first, all hidden but {@code
   * visibleMember}.
   */
  private static VersionSetFixture largeHiddenSet(
      VersionSetFixture fixture, boolean snapshots, Urn visibleMember) {
    final List<Urn> indexed = new ArrayList<>();
    for (int i = LARGE_SET - 1; i >= 0; i--) {
      final Urn member = dataset(String.format("m%03d", i));
      final VersionProperties properties =
          snapshots
              ? snapshot(S, String.valueOf(i + 1), String.format("AAAAA%03d", i))
              : version(S, String.format("m%03d", i));
      fixture.stored(
          member,
          properties.setIsLatest(false),
          member.equals(visibleMember) ? new Status() : hidden());
      indexed.add(member);
    }
    return fixture.indexed(S, indexed.toArray(new Urn[0]));
  }

  @Test
  public void testAllHiddenSetIsNotWalkedOnEveryWrite() {
    final Urn highest = dataset("m249");
    final Urn draft = dataset("new-draft");
    final VersionSetFixture fixture =
        largeHiddenSet(new VersionSetFixture().stored(S, classicSet(highest)), false, null);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(statusWrite(draft, hidden(), null), versionWrite(draft, version(S, "n"))));

    assertSetLatest(results, S, draft);
    assertEquals(flagWritten(results, draft), Boolean.FALSE);
    assertTrue(fixture.scrolls() <= 2, "scrolls " + fixture.scrolls());
  }

  @Test
  public void testAllHiddenHeadSetKeepsItsPointerWithoutAWalk() {
    final Urn highest = dataset("m249");
    final Urn draft = dataset("new-snapshot");
    final VersionSetFixture fixture =
        largeHiddenSet(
            new VersionSetFixture().stored(S, headSet(H, highest)).stored(H, head(S)), true, null);
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(
                statusWrite(draft, hidden(), null),
                versionWrite(draft, snapshot(S, "251", "AAAAZZZZ"), null, markedFor(draft))));

    assertTrue(setWrites(results, S).isEmpty(), describe(results));
    assertEquals(flagWritten(results, draft), Boolean.FALSE);
    assertTrue(versionWrites(results, H).isEmpty());
    assertTrue(fixture.scrolls() <= 2, "scrolls " + fixture.scrolls());
  }

  @Test
  public void testTheOneVisibleMemberOfALargeSetWinsFromTheFirstPage() {
    final Urn highest = dataset("m249");
    final Urn visible = dataset("m099");
    final Urn draft = dataset("new-draft");
    final VersionSetFixture fixture =
        largeHiddenSet(new VersionSetFixture().stored(S, classicSet(highest)), false, visible);
    // m099, ranked 151st in the index, is the only visible member.
    final List<ChangeMCP> results =
        fixture.bothSideEffects(
            List.of(statusWrite(draft, hidden(), null), versionWrite(draft, version(S, "n"))));

    assertSetLatest(results, S, visible);
    assertEquals(flagWritten(results, visible), Boolean.TRUE);
    assertEquals(flagWritten(results, draft), Boolean.FALSE);
    assertEquals(fixture.scrolls(), 1, "one page of visible members");
  }

  // ---------------------------------------------------------------------------
  // Classic sets don't depend on entitySnapshotting (F1)
  // ---------------------------------------------------------------------------

  @DataProvider(name = "classicScenarios")
  public Object[][] classicScenarios() {
    return new Object[][] {
      {"U1", (Supplier<Scenario>) VersionSetLatestRuleTest::linkBelowLatest},
      {"U2", (Supplier<Scenario>) VersionSetLatestRuleTest::resendOfTheLatest},
      {"U4", (Supplier<Scenario>) VersionSetLatestRuleTest::latestSortIdLowered},
      {"U5", (Supplier<Scenario>) VersionSetLatestRuleTest::latestMovesAway},
      {"U7", (Supplier<Scenario>) VersionSetLatestRuleTest::pointerAtANonMember},
      {"U18", (Supplier<Scenario>) VersionSetLatestRuleTest::newSetInOneBatch},
      {"U20", (Supplier<Scenario>) VersionSetLatestRuleTest::draftCreatedInTheSameBatch},
      {"U23", (Supplier<Scenario>) VersionSetLatestRuleTest::publishDraftWhileResendingAnother},
    };
  }

  @Test(dataProvider = "classicScenarios")
  public void testClassicDecisionsAreTheSameWithSnapshottingOnAndOff(
      String name, Supplier<Scenario> scenario) {
    final List<Change> off = changes(runWithSnapshotting(scenario.get(), false));
    final List<Change> on = changes(runWithSnapshotting(scenario.get(), true));

    assertFalse(off.isEmpty(), name);
    assertEquals(on, off, name);
    for (Change change : on) {
      assertFalse(change.marked(), name + ": classic write carries a snapshot marker");
      assertNull(change.precondition(), name + ": classic write carries a precondition");
    }
  }

  private record Change(
      Urn urn,
      String aspectName,
      ChangeType changeType,
      DataMap aspect,
      String precondition,
      DataMap systemMetadata,
      boolean marked) {}

  private static List<ChangeMCP> runWithSnapshotting(Scenario scenario, boolean snapshotting) {
    final RetrieverContext context = scenario.fixture().context();
    final OperationFingerprint ctx = mock(OperationFingerprint.class);
    if (snapshotting) {
      new VersionSnapshotMarkerMutator()
          .setConfig(VersionSnapshotMarkerMutator.config(true))
          .applyWriteMutation(ctx, List.copyOf(scenario.batch()), context)
          .forEach(pair -> {});
    }
    return scenario.fixture().bothSideEffects(ctx, context, scenario.batch());
  }

  private static List<Change> changes(List<ChangeMCP> results) {
    final List<Change> changes = new ArrayList<>();
    for (ChangeMCP result : results) {
      final SystemMetadata metadata = result.getSystemMetadata();
      DataMap metadataData = null;
      if (metadata != null) {
        metadataData = new DataMap(metadata.data());
        metadataData.remove("lastObserved");
      }
      changes.add(
          new Change(
              result.getUrn(),
              result.getAspectName(),
              result.getChangeType(),
              result.getRecordTemplate() == null ? null : result.getRecordTemplate().data(),
              result.getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null),
              metadataData,
              VersionSnapshotMarker.hasMarker(metadata)));
    }
    return changes;
  }

  // ---------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------

  private static void assertSetLatest(List<? extends MCPItem> results, Urn set, Urn latest) {
    final List<? extends MCPItem> writes = setWrites(results, set);
    assertEquals(writes.size(), 1, "one decision per set:\n" + describe(results));
    assertEquals(writes.get(0).getAspect(VersionSetProperties.class).getLatest(), latest);
  }

  private static void assertMarkedFor(List<? extends MCPItem> results, Urn snapshot) {
    final MCPItem write = versionWrites(results, snapshot).get(0);
    assertTrue(
        VersionSnapshotMarker.isSnapshotWrite(snapshot, write.getSystemMetadata()),
        snapshot + " keeps its own marker");
  }
}
