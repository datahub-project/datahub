package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.entity.versioning.sideeffects.VersionSetFixture.*;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.Member;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.RepairPlan;
import com.linkedin.versionset.VersionSetProperties;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

/**
 * Planning the one-time repair of a stored classic version set: the same latest rule the write path
 * applies, over every member of the set.
 */
public class VersionSetRepairPlanTest {

  private static final Urn S = versionSet("repair-s");
  private static final Urn S2 = versionSet("repair-s2");
  private static final Urn V1 = dataset("repair-v1");
  private static final Urn V2 = dataset("repair-v2");
  private static final Urn V3 = dataset("repair-v3");
  private static final Urn X = dataset("repair-x");
  private static final Urn GONE = dataset("repair-gone");
  private static final Urn H = dataset("repair-head");
  private static final Urn SNAP1 = dataset("repair-snapshot1");

  private static final String A = "AAAAAAAA";
  private static final String B = "AAAAAAAB";
  private static final String C = "AAAAAAAC";

  private static Optional<RepairPlan> plan(VersionSetFixture fixture, Urn set) {
    final Aspect storedAspect =
        fixture
            .aspectRetriever()
            .getLatestAspectObject(
                mock(OperationFingerprint.class), set, VERSION_SET_PROPERTIES_ASPECT_NAME);
    final VersionSetProperties stored = new VersionSetProperties(storedAspect.data());
    return VersioningSideEffectSupport.planRepair(
        mock(OperationFingerprint.class), set, stored, "dataset", fixture.context());
  }

  private static RepairPlan present(Optional<RepairPlan> plan) {
    assertTrue(plan.isPresent(), "expected a plan");
    return plan.get();
  }

  private static Set<Urn> urns(List<Member> members) {
    return members.stream().map(Member::urn).collect(Collectors.toSet());
  }

  /** U1: older members without a flag show in search. */
  @Test
  public void missingFlagsOnOlderMembersArePlanned() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V3))
            .stored(V1, version(S, A))
            .stored(V2, version(S, B))
            .stored(V3, version(S, C, true))
            .indexed(S, V3, V2, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertEquals(plan.winner().urn(), V3);
    assertEquals(plan.target(), V3);
    assertFalse(plan.pointerWrong());
    assertFalse(plan.winnerFlagWrong());
    assertEquals(urns(plan.wrongFlags()), Set.of(V1, V2));
  }

  /** U2: two members flagged latest. */
  @Test
  public void twoTrueFlagsPlanDemotion() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V3))
            .stored(V1, version(S, A, false))
            .stored(V2, version(S, B, true))
            .stored(V3, version(S, C, true))
            .indexed(S, V3, V2, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertFalse(plan.pointerWrong());
    assertFalse(plan.winnerFlagWrong());
    assertEquals(urns(plan.wrongFlags()), Set.of(V2));
  }

  /** U3: the pointer names a soft-deleted member. */
  @Test
  public void hiddenPointerMovesToNewestVisible() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, A, false))
            .stored(V2, version(S, B, true), new Status().setRemoved(true))
            .indexed(S, V2, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertEquals(plan.winner().urn(), V1);
    assertTrue(plan.winner().visible());
    assertTrue(plan.pointerWrong());
    assertTrue(plan.winnerFlagWrong());
    assertEquals(urns(plan.wrongFlags()), Set.of(V2));
  }

  /** U4: the pointer names a member in a stage hidden from search. */
  @Test
  public void hiddenStagePointerMovesToNewestVisible() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, A, false))
            .stored(V2, version(S, B, true), hidden())
            .indexed(S, V2, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertEquals(plan.winner().urn(), V1);
    assertTrue(plan.pointerWrong());
    assertTrue(plan.winnerFlagWrong());
    assertEquals(urns(plan.wrongFlags()), Set.of(V2));
  }

  /** U5: the pointer names an entity that no longer exists. */
  @Test
  public void danglingPointerIsReplaced() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(GONE))
            .stored(V1, version(S, A, false))
            .stored(V2, version(S, B, false))
            .indexed(S, GONE, V2, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertEquals(plan.winner().urn(), V2);
    assertTrue(plan.pointerWrong());
    assertTrue(plan.winnerFlagWrong());
    assertFalse(urns(plan.wrongFlags()).contains(GONE));
    assertEquals(urns(plan.wrongFlags()), Set.of());
  }

  /** U6: the pointer names another set's latest; that member is never planned. */
  @Test
  public void pointerAtOtherSetsMemberIsNotTouched() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(X))
            .stored(S2, classicSet(X))
            .stored(X, version(S2, "ZZZZZZZZ", true))
            .stored(V1, version(S, A))
            .stored(V2, version(S, B))
            .indexed(S, X, V2, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertEquals(plan.winner().urn(), V2);
    assertTrue(plan.pointerWrong());
    assertNotEquals(plan.winner().urn(), X);
    assertFalse(urns(plan.wrongFlags()).contains(X));
    assertEquals(urns(plan.wrongFlags()), Set.of(V1));
  }

  /** U7: a stale pin on an older visible member is corrected. */
  @Test
  public void pointerAtOlderVisibleMemberMovesUp() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V1))
            .stored(V1, version(S, A, true))
            .stored(V2, version(S, B, false))
            .indexed(S, V2, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertEquals(plan.winner().urn(), V2);
    assertTrue(plan.pointerWrong());
    assertTrue(plan.winnerFlagWrong());
    assertEquals(urns(plan.wrongFlags()), Set.of(V1));
  }

  /** U8: the index lags; the stored pointer is a member it doesn't know yet. */
  @Test
  public void storedPointerMissingFromIndexIsCandidate() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V3))
            .stored(V1, version(S, A, false))
            .stored(V3, version(S, C, true))
            .indexed(S, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertEquals(plan.winner().urn(), V3);
    assertTrue(plan.isEmpty(), plan.toString());
  }

  /** U9: no member is visible: the pointer names the highest, nothing is flagged latest. */
  @Test
  public void noVisibleMemberPointsAtFirstUnflagged() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V1))
            .stored(V1, version(S, A, true), new Status().setRemoved(true))
            .stored(V2, version(S, B), new Status().setRemoved(true))
            .indexed(S, V2, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertEquals(plan.winner().urn(), V2);
    assertFalse(plan.winner().visible());
    assertEquals(plan.target(), V2);
    assertTrue(plan.pointerWrong());
    assertTrue(plan.winnerFlagWrong());
    assertEquals(urns(plan.wrongFlags()), Set.of(V1));
  }

  /** U10: a set over several index pages, the newest 120 soft-deleted. */
  @Test
  public void pagesBeyondFirstPage() {
    final VersionSetFixture fixture = new VersionSetFixture();
    final List<Urn> highestFirst = new ArrayList<>();
    for (int i = 249; i >= 0; i--) {
      final Urn member = dataset("repair-page-" + i);
      highestFirst.add(member);
      final String sortId = String.format("S%07d", i);
      if (i >= 130) {
        fixture.stored(member, version(S, sortId, i == 249), new Status().setRemoved(true));
      } else {
        fixture.stored(member, version(S, sortId));
      }
    }
    fixture.stored(S, classicSet(highestFirst.get(0))).indexed(S, highestFirst.toArray(Urn[]::new));

    final RepairPlan plan = present(plan(fixture, S));

    // The 121st from the top.
    assertEquals(plan.winner().urn(), highestFirst.get(120));
    assertTrue(plan.pointerWrong());
    assertTrue(plan.winnerFlagWrong());
    final Set<Urn> wrong = urns(plan.wrongFlags());
    // The flagged top member, and every visible member below the winner (they carry no flag).
    assertEquals(wrong.size(), 130);
    assertTrue(wrong.contains(highestFirst.get(249)), "page 3 member planned");
    assertTrue(wrong.contains(highestFirst.get(0)));
  }

  /** U11: a healthy set plans nothing. */
  @Test
  public void healthySetPlansNothing() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, A, false))
            .stored(V2, version(S, B, true))
            .stored(V3, version(S, C, false), hidden())
            .indexed(S, V3, V2, V1);

    final RepairPlan plan = present(plan(fixture, S));

    assertTrue(plan.isEmpty(), plan.toString());
  }

  /** U12: a stage that can't be read fails the plan; nothing is guessed. */
  @Test
  public void failedStageReadPropagates() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, classicSet(V2))
            .stored(V1, version(S, A, false))
            .stored(V2, version(S, B, true), inStage(UNREADABLE_STAGE))
            .indexed(S, V2, V1);

    expectThrows(IllegalStateException.class, () -> plan(fixture, S));
  }

  /** A set whose members are all gone plans nothing; it is never deleted. */
  @Test
  public void setWithoutMembersPlansNothing() {
    final VersionSetFixture fixture = new VersionSetFixture().stored(S, classicSet(GONE));

    assertTrue(plan(fixture, S).isEmpty());
  }

  /** H2: a set with a HEAD is never planned, and nothing is read. */
  @Test
  public void headSetPlansNothing() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(S, headSet(H, SNAP1))
            .stored(H, head(S))
            .stored(SNAP1, snapshot(S, "1", A))
            .indexed(S, H, SNAP1);

    assertTrue(plan(fixture, S).isEmpty());
    assertEquals(fixture.scrolls(), 0);
    assertTrue(fixture.reads(VERSION_PROPERTIES_ASPECT_NAME).isEmpty());
  }
}
