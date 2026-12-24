package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.connectionregistry.ClaimFixtures.disagreeing;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.holders;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.intent;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.name;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.notice;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.reporter;
import static com.linkedin.metadata.connectionregistry.ClaimParticipants.isConflicted;
import static com.linkedin.metadata.connectionregistry.ClaimParticipants.isDisputed;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.metadata.connectionregistry.ClaimFixtures.Store;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

/** Connector runs, ported from the Python claim tests; one store per connection. */
public class ClaimPlannerConnectorTest {

  @Test
  public void testFirstClaimIsCreatedAndHeldByTheRun() {
    Store store = new Store();

    ClaimPlan plan = store.run("sf-prod", "prod_a", "server:one");

    assertEquals(plan.transition(), ClaimTransition.CREATE);
    DataPlatformConnectionInfo info = store.claim();
    assertEquals(info.getConnectionNamespace(), ClaimFixtures.NAMESPACE);
    assertEquals(name(info.getInstance()), "prod_a");
    assertEquals(holders(info), List.of("sf-prod"));
    assertEquals(info.getOrigin(), DataPlatformConnectionClaimOrigin.CONNECTOR);
    assertEquals(info.getState(), DataPlatformConnectionClaimState.ACTIVE);
    assertEquals(info.getNormalizerVersion(), Integer.valueOf(ConnectionKeys.NORMALIZER_VERSION));
    assertEquals(
        intent("prod_a", null).connectionUrn().getId(),
        ConnectionKeys.connectionId("postgres", ClaimFixtures.NAMESPACE));
  }

  @Test
  public void testUnchangedClaimWritesNothing() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");

    ClaimPlan plan = store.run("sf-prod", "prod_a");

    assertTrue(plan.unchanged());
    assertEquals(store.writes, 1);
  }

  @Test
  public void testSecondPipelineJoins() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");

    assertEquals(store.run("sf-prod-usage", "prod_a").transition(), ClaimTransition.JOIN);
    assertEquals(holders(store.claim()), List.of("sf-prod", "sf-prod-usage"));
  }

  @Test
  public void testRecipesThatDisagreeOnEnvClearIt() {
    Store store = new Store();
    store.runIn("sf-prod", "prod_a", "PROD");

    ClaimPlan dev = store.runIn("sf-dev", "prod_a", "DEV");
    ClaimPlan again = store.runIn("sf-prod", "prod_a", "PROD");

    assertNull(ClaimPlanner.envOf(store.claim()));
    assertNotNull(notice(dev, ClaimNotice.Kind.ENV_CONFLICT));
    assertNotNull(notice(again, ClaimNotice.Kind.ENV_CONFLICT));
    assertTrue(again.unchanged());
    assertEquals(store.writes, 2);
  }

  @Test
  public void testARecipeWithoutAnInstanceIsNotForgottenWhenAnotherClaimsItsServer() {
    Store store = new Store();

    ClaimPlan plan = store.run("sf-prod", null);

    // No recipe holds an instance, so consumers build URNs as they would without the claim.
    assertEquals(plan.transition(), ClaimTransition.AGREE);
    assertEquals(plan.notices(), List.of());
    assertEquals(ClaimResolution.of(store.claim()), ClaimResolution.WITHDRAWN);

    store.run("test", "prod_b");

    // Lineage to sf-prod's tables works without an instance; a newcomer must not move it.
    assertEquals(holders(store.claim()), List.of("test"));
    assertEquals(disagreeing(store.claim()), List.of("sf-prod=null"));
    assertEquals(ClaimResolution.of(store.claim()), ClaimResolution.CONFLICTED);

    store.run("sf-prod", "prod_b");

    assertEquals(ClaimResolution.of(store.claim()), ClaimResolution.RESOLVES);
  }

  @Test
  public void testARecipeWithoutAnInstanceTurnsOffARetiredClaimOnlyWhileItIsThere() {
    Store store = new Store();
    store.run("gone", "prod_a");
    store.release("gone");

    store.run("sf-prod", null);

    assertEquals(disagreeing(store.claim()), List.of("sf-prod=null"));
    assertTrue(isConflicted(store.claim()));

    store.release("sf-prod");

    assertEquals(ClaimFixtures.name(store.claim().getInstance()), "prod_a");
    assertEquals(ClaimResolution.of(store.claim()), ClaimResolution.RESOLVES);
  }

  @Test
  public void testAReturningRecipeDoesNotMoveOneThatWorkedWithoutAnInstanceMeanwhile() {
    Store store = new Store();
    store.run("gone", "prod_a");
    store.release("gone");
    store.run("sf-prod", null);

    store.run("gone", "prod_a");
    assertTrue(isConflicted(store.claim()));

    store.release("sf-prod");
    assertEquals(ClaimResolution.of(store.claim()), ClaimResolution.RESOLVES);
  }

  @Test
  public void testARecipeThatDropsItsOwnInstanceStillWithdrawsTheClaim() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");

    assertEquals(store.run("sf-prod", null).transition(), ClaimTransition.WITHDRAW);
    assertEquals(ClaimResolution.of(store.claim()), ClaimResolution.WITHDRAWN);
  }

  @Test
  public void testRecipeThatDropsItsInstanceWithdrawsItsClaim() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");

    assertEquals(store.run("sf-prod", null).transition(), ClaimTransition.WITHDRAW);
    DataPlatformConnectionInfo stored = store.claim();
    assertFalse(stored.hasInstance());
    assertEquals(stored.getState(), DataPlatformConnectionClaimState.WITHDRAWN);
    assertEquals(store.run("sf-prod", null).transition(), ClaimTransition.AGREE);

    ClaimPlan taken = store.run("other", "prod_b");

    assertNull(notice(taken, ClaimNotice.Kind.REJECTED));
    DataPlatformConnectionInfo moved = store.claim();
    assertEquals(moved.getState(), DataPlatformConnectionClaimState.ACTIVE);
    // The withdrawn recipe still ingests this server without an instance, so the takeover keeps
    // it as a conflict rather than resolving its tables to prod_b.
    assertEquals(holders(moved), List.of("other"));
    assertEquals(disagreeing(moved), List.of("sf-prod=null"));
    assertTrue(isConflicted(moved));
  }

  @Test
  public void testRecipeWithoutAnInstanceConflictsWithASharedClaim() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("sf-prod-usage", "prod_a");

    ClaimPlan plan = store.run("sf-prod", null);

    DataPlatformConnectionInfo stored = store.claim();
    assertEquals(name(stored.getInstance()), "prod_a");
    assertEquals(holders(stored), List.of("sf-prod-usage"));
    assertEquals(disagreeing(stored), List.of("sf-prod=null"));
    assertTrue(isDisputed(stored) && !isConflicted(stored));
    assertNotNull(notice(plan, ClaimNotice.Kind.CONFLICTED));
  }

  @Test
  public void testRecipeWithoutAnInstanceConflictsWithAClaimItNeverHeld() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");

    ClaimPlan first = store.run("sf-adhoc", null);
    ClaimPlan again = store.run("sf-adhoc", null);

    DataPlatformConnectionInfo stored = store.claim();
    assertEquals(holders(stored), List.of("sf-prod"));
    // A one-off recipe cannot take away the instance consumers already resolve.
    assertTrue(isDisputed(stored) && !isConflicted(stored));
    assertNotNull(notice(first, ClaimNotice.Kind.CONFLICTED));
    assertNotNull(notice(again, ClaimNotice.Kind.CONFLICTED));
    assertEquals(store.writes, 2);
  }

  @Test
  public void testOnlyClaimantCanChangeTheEnv() {
    Store store = new Store();
    store.runIn("sf-prod", "prod_a", "PROD");

    ClaimPlan plan = store.runIn("sf-prod", "prod_a", "DEV");

    assertEquals(ClaimPlanner.envOf(store.claim()), "DEV");
    assertNull(notice(plan, ClaimNotice.Kind.ENV_CONFLICT));
  }

  @Test
  public void testAnEstablishedClaimKeepsResolvingWhenAnotherRecipeDisagrees() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");

    ClaimPlan other = store.run("other", "prod_b");
    ClaimPlan first = store.run("sf-prod", "prod_a");

    DataPlatformConnectionInfo stored = store.claim();
    assertEquals(name(stored.getInstance()), "prod_a");
    assertEquals(holders(stored), List.of("sf-prod"));
    assertEquals(disagreeing(stored), List.of("other=prod_b"));
    assertTrue(stored.isEstablished());
    assertTrue(isDisputed(stored) && !isConflicted(stored));
    assertEquals(other.transition(), ClaimTransition.CONFLICT);
    assertNull(notice(other, ClaimNotice.Kind.REJECTED));
    // Both recipes are told, not only the one that ran second.
    assertNotNull(notice(other, ClaimNotice.Kind.CONFLICTED));
    assertNotNull(notice(first, ClaimNotice.Kind.CONFLICTED));
    assertTrue(first.unchanged());
  }

  @Test
  public void testRecipeCanMoveItsOwnClaimToAnotherInstance() {
    Store store = new Store();
    store.run("sf-prod", "prod_a", "server:one");

    ClaimPlan plan = store.run("sf-prod", "prod_b");

    assertEquals(plan.transition(), ClaimTransition.MOVE);
    assertNull(notice(plan, ClaimNotice.Kind.REJECTED));
    assertEquals(name(store.claim().getInstance()), "prod_b");
    assertEquals(holders(store.claim()), List.of("sf-prod"));
  }

  @Test
  public void testClaimSharedWithAnotherPipelineCannotBeMoved() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("sf-prod-usage", "prod_a");

    ClaimPlan plan = store.run("sf-prod", "prod_b");

    DataPlatformConnectionInfo stored = store.claim();
    assertEquals(name(stored.getInstance()), "prod_a");
    // It no longer presents prod_a, so it stops holding the claim there.
    assertEquals(holders(stored), List.of("sf-prod-usage"));
    assertEquals(disagreeing(stored), List.of("sf-prod=prod_b"));
    assertNotNull(notice(plan, ClaimNotice.Kind.CONFLICTED));
  }

  @Test
  public void testRecipesSharingAClaimCanMoveItTogether() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("sf-prod-usage", "prod_a");

    store.run("sf-prod", "prod_b");
    ClaimPlan moved = store.run("sf-prod-usage", "prod_b");
    ClaimPlan joined = store.run("sf-prod", "prod_b");

    assertNull(notice(moved, ClaimNotice.Kind.REJECTED));
    assertNull(notice(joined, ClaimNotice.Kind.REJECTED));
    assertEquals(name(store.claim().getInstance()), "prod_b");
    assertEquals(holders(store.claim()), List.of("sf-prod", "sf-prod-usage"));
  }

  @Test
  public void testAConflictIsRecordedOnce() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");

    store.run("other", "prod_b");
    ClaimPlan again = store.run("other", "prod_b");

    assertTrue(again.unchanged());
    assertEquals(store.writes, 2);
    assertEquals(holders(store.claim()), List.of("sf-prod"));
  }

  @Test
  public void testConflictHealsWhenTheOtherRecipeAgrees() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("other", "prod_b");

    ClaimPlan plan = store.run("other", "prod_a");

    assertEquals(holders(store.claim()), List.of("other", "sf-prod"));
    assertEquals(disagreeing(store.claim()), List.of());
    assertNull(notice(plan, ClaimNotice.Kind.CONFLICTED));
  }

  @Test
  public void testConflictHealsWhenTheClaimantMovesToTheOtherInstance() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("other", "prod_b");

    store.run("sf-prod", "prod_b");

    assertEquals(name(store.claim().getInstance()), "prod_b");
    assertEquals(holders(store.claim()), List.of("other", "sf-prod"));
    assertEquals(disagreeing(store.claim()), List.of());
  }

  @Test
  public void testMovingClaimClearsAnEnvAJoiningRecipeDoesNotShare() {
    Store store = new Store();
    store.runIn("sf-prod", "prod_a", "PROD");
    store.runIn("other", "prod_b", "DEV");

    store.runIn("sf-prod", "prod_b", "PROD");

    // "other" joins on DEV: publishing PROD would move its tables until it runs again.
    assertEquals(holders(store.claim()), List.of("other", "sf-prod"));
    assertNull(ClaimPlanner.envOf(store.claim()));
  }

  @Test
  public void testMovingClaimKeepsAnEnvAJoiningRecipeShares() {
    Store store = new Store();
    store.runIn("sf-prod", "prod_a", "PROD");
    store.runIn("other", "prod_b", "PROD");

    store.runIn("sf-prod", "prod_b", "PROD");

    assertEquals(ClaimPlanner.envOf(store.claim()), "PROD");
  }

  @Test
  public void testAHolderMovingItsInstanceKeepsADisputedClaimResolving() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("adhoc", null);

    store.run("sf-prod", "prod_b");

    // Its own tables now live under prod_b; switching the server off would turn their edges into
    // ghosts because of a recipe that was already wrong under prod_a.
    assertEquals(name(store.claim().getInstance()), "prod_b");
    assertTrue(isDisputed(store.claim()) && !isConflicted(store.claim()));
  }

  @Test
  public void testAWithdrawnHolderClaimingANewInstanceStartsOver() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("other", "prod_b");
    store.run("sf-prod", null);

    store.run("sf-prod", "prod_c");

    // prod_c never resolved while "other" disagreed, so it is not the incumbent.
    assertEquals(name(store.claim().getInstance()), "prod_c");
    assertTrue(isConflicted(store.claim()));
  }

  @Test
  public void testARecipeWithoutAnInstanceDoesNotInheritAWithdrawnClaim() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("adhoc", null);
    store.run("other", "prod_b");
    store.run("sf-prod", null);

    store.run("adhoc", "prod_x");

    assertFalse(store.claim().isEstablished());
  }

  @Test
  public void testADifferentServerBehindTheSameAddressSwitchesTheClaimOff() {
    Store store = new Store();
    store.run("first", "prod_a", "server:one");

    store.run("second", "prod_b", "server:two");

    assertTrue(isConflicted(store.claim()));
  }

  @Test
  public void testAReplacedServerIsOffUntilThePausedRecipeRunsOrIsReleased() {
    Store ran = replacedWhileAnotherRecipeIsPaused();
    assertTrue(isConflicted(ran.claim()));
    ran.run("paused", "prod_b", "server:two");
    assertTrue(isDisputed(ran.claim()) && !isConflicted(ran.claim()));

    Store released = replacedWhileAnotherRecipeIsPaused();
    released.release("paused");
    assertEquals(ClaimResolution.of(released.claim()), ClaimResolution.RESOLVES);
  }

  /** The database is rebuilt behind its host name, and only the holder has run since. */
  private static Store replacedWhileAnotherRecipeIsPaused() {
    Store store = new Store();
    store.run("first", "prod_a", "server:one");
    store.run("paused", "prod_b", "server:one");
    store.run("first", "prod_a", "server:two");
    return store;
  }

  @Test
  public void testAClaimResolvesAgainOnceTheRecipesReadOneServer() {
    Store store = new Store();
    store.run("first", "prod_a", "aws:account:x");
    store.run("second", "prod_b", "aws:account:y");
    assertTrue(isConflicted(store.claim()));

    store.run("second", "prod_b", "aws:account:x");

    assertTrue(isDisputed(store.claim()) && !isConflicted(store.claim()));
  }

  @Test
  public void testTwoServersThatEndUpOnOneInstanceAreWarnedAbout() {
    Store store = convergedOnTwoServers();

    DataPlatformConnectionInfo stored = store.claim();
    ClaimPlan third = store.run("third", "prod_b", "server:one");
    assertNotNull(notice(third, ClaimNotice.Kind.SHARED_INSTANCE));
    assertEquals(name(stored.getInstance()), "prod_b");

    Store oneServer = new Store();
    oneServer.run("first", "prod_b", "server:one");
    assertNull(
        notice(oneServer.run("second", "prod_b", "server:one"), ClaimNotice.Kind.SHARED_INSTANCE));
  }

  @Test
  public void testTheJoiningServerIsWarnedOnEveryRun() {
    Store store = convergedOnTwoServers();

    ClaimPlan plan = store.run("second", "prod_b", "server:two");

    assertEquals(
        notice(plan, ClaimNotice.Kind.SHARED_INSTANCE),
        ClaimFixtures.NAMESPACE + ": " + store.claim().getInstance());
    Map<String, List<String>> servers =
        store.claim().getParticipants().stream()
            .collect(
                Collectors.toMap(
                    DataPlatformConnectionParticipant::getPipeline,
                    p -> List.copyOf(p.getFingerprints())));
    assertEquals(servers, Map.of("first", List.of("server:one"), "second", List.of("server:two")));
    assertFalse(isDisputed(store.claim()));
  }

  @Test
  public void testAServerThatSplitOffAfterJoiningTurnsTheClaimOff() {
    Store store = convergedOnTwoServers();

    store.run("second", "prod_c", "server:two");

    assertEquals(name(store.claim().getInstance()), "prod_b");
    assertTrue(isConflicted(store.claim()));
  }

  @Test
  public void testAServerThatDroppedItsInstanceAfterJoiningTurnsTheClaimOff() {
    Store store = convergedOnTwoServers();

    store.run("second", null, "server:two");

    assertTrue(isConflicted(store.claim()));
  }

  @Test
  public void testTheRemainingHolderIsComparedWhenTheOtherOneLeaves() {
    Store store = new Store();
    store.run("first", "marketing", "aws:account:x");
    store.run("second", "marketing", "aws:account:x");
    store.run("second", "marketing", "aws:account:y");

    store.run("first", "sales", "aws:account:x");

    DataPlatformConnectionInfo stored = store.claim();
    assertEquals(holders(stored), List.of("second"));
    assertEquals(ClaimParticipants.identity(stored), java.util.Set.of("aws:account:y"));
    assertTrue(isConflicted(stored));
  }

  @Test
  public void testRecipesOnTwoServersThatAgreeResolveAfterAMismatch() {
    Store store = new Store();
    store.run("first", "marketing", "aws:account:x");
    store.run("second", "sales", "aws:account:y");
    assertTrue(isConflicted(store.claim()));

    store.run("first", "sales", "aws:account:x");

    DataPlatformConnectionInfo stored = store.claim();
    assertEquals(holders(stored), List.of("first", "second"));
    assertEquals(
        ClaimParticipants.identity(stored), java.util.Set.of("aws:account:x", "aws:account:y"));
    assertFalse(isConflicted(stored));
  }

  @Test
  public void testTwoRecipesOnEachOfTwoServersAreAllWarned() {
    Store store = new Store();
    store.run("a1", "marketing", "aws:account:x");
    store.run("a2", "marketing", "aws:account:x");
    store.run("b1", "marketing", "aws:account:y");
    store.run("b2", "marketing", "aws:account:y");

    List<String> warned =
        List.of("a1:x", "a2:x", "b1:y", "b2:y").stream()
            .filter(
                run -> {
                  String[] parts = run.split(":");
                  return notice(
                          store.run(parts[0], "marketing", "aws:account:" + parts[1]),
                          ClaimNotice.Kind.SHARED_INSTANCE)
                      != null;
                })
            .map(run -> run.split(":")[0])
            .toList();

    assertEquals(warned, List.of("a1", "a2", "b1", "b2"));
  }

  @Test
  public void testTheOnlyHolderPointingAtANewServerIsNotWarned() {
    Store store = new Store();
    store.run("first", "prod_a", "server:one");

    ClaimPlan plan = store.run("first", "prod_a", "server:two");

    assertNull(notice(plan, ClaimNotice.Kind.SHARED_INSTANCE));
    assertEquals(ClaimParticipants.identity(store.claim()), java.util.Set.of("server:two"));
    assertFalse(isDisputed(store.claim()));
  }

  @Test
  public void testTheSameServerUnderAnotherInstanceKeepsTheClaim() {
    Store store = new Store();
    store.run("first", "prod_a", "server:one");

    store.run("second", "prod_b", "server:one");

    assertTrue(isDisputed(store.claim()) && !isConflicted(store.claim()));
  }

  @Test
  public void testRecipeThatDropsItsInstanceOnAClaimItConflictsWithAgrees() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("other", "prod_b");
    store.run("sf-prod", null);

    ClaimPlan plan = store.run("other", null);

    assertFalse(store.claim().hasInstance());
    assertEquals(disagreeing(store.claim()), List.of());
    assertEquals(plan.transition(), ClaimTransition.AGREE);
    assertNull(notice(plan, ClaimNotice.Kind.CONFLICTED));
  }

  @Test
  public void testARunThatCannotReadItsServerKeepsTheOneItReportedBefore() {
    Store store = new Store();
    store.run("first", "marketing", "aws:account:x");
    store.run("second", "marketing", "aws:account:y");

    store.run("second", "sales");

    // Its last known server still tells the split apart from a rename.
    assertTrue(isConflicted(store.claim()));
  }

  @Test
  public void testCustomEnvIsClaimedAsWritten() {
    Store store = new Store();

    store.runIn("sf-prod", "prod_a", "QA_EU");

    assertEquals(ClaimPlanner.envOf(store.claim()), "QA_EU");
  }

  @Test
  public void testEachRunIsDecidedAsOneTransition() {
    Store store = new Store();
    assertEquals(plan(store, "sf-prod", "prod_a"), ClaimTransition.CREATE);
    assertEquals(plan(new Store(), "sf-prod", null), ClaimTransition.AGREE);
    store.run("sf-prod", "prod_a");
    assertEquals(plan(store, "sf-prod", "prod_a"), ClaimTransition.JOIN);
    assertEquals(plan(store, "sf-prod", "prod_b"), ClaimTransition.MOVE);
    assertEquals(plan(store, "other", "prod_b"), ClaimTransition.CONFLICT);
    assertEquals(plan(store, "other", null), ClaimTransition.CONFLICT);
    assertEquals(plan(store, "sf-prod", null), ClaimTransition.WITHDRAW);
    store.run("sf-prod", null);
    assertEquals(plan(store, "other", null), ClaimTransition.AGREE);
  }

  @Test
  public void testARunOnALaterDayRecordsItAndASecondRunThatDayWritesNothing() {
    Store store = new Store();
    store.run("p1", "prod_a");
    ClaimReporter tomorrow =
        new ClaimReporter("p1", ClaimFixtures.ACTOR, ClaimFixtures.DAY + 86_400_000L);

    ClaimPlan first =
        store.apply(
            ClaimPlanner.planConnectorClaim(intent("prod_a", "PROD"), store.stored, tomorrow));
    ClaimPlan second =
        store.apply(
            ClaimPlanner.planConnectorClaim(intent("prod_a", "PROD"), store.stored, tomorrow));

    assertNotNull(first.write());
    assertEquals(
        store.claim().getParticipants().get(0).getLastReportedAt().longValue(), tomorrow.day());
    assertTrue(second.unchanged());
  }

  private static ClaimTransition plan(Store store, String pipeline, String instance) {
    return ClaimPlanner.planConnectorClaim(
            intent(instance, "PROD"), store.stored, reporter(pipeline))
        .transition();
  }

  private static Store convergedOnTwoServers() {
    Store store = new Store();
    store.run("first", "prod_a", "server:one");
    store.run("second", "prod_b", "server:two");
    store.run("first", "prod_b", "server:one");
    store.run("second", "prod_b", "server:two");
    return store;
  }
}
