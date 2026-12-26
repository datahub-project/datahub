package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.connectionregistry.ClaimFixtures.PLATFORM;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.disagreeing;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.holders;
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

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.metadata.connectionregistry.ClaimFixtures.Store;
import java.util.List;
import java.util.Set;
import org.testng.annotations.Test;

/** Manual claims, hand-back and release, ported from the Python claim and CLI tests. */
public class ClaimPlannerManualReleaseTest {

  private static final DataPlatformConnectionClaimOrigin MANUAL =
      DataPlatformConnectionClaimOrigin.MANUAL;
  private static final DataPlatformConnectionClaimState RETIRED =
      DataPlatformConnectionClaimState.RETIRED;

  @Test
  public void testConnectorCannotMoveAManualClaimItIsListedOn() {
    Store store = new Store();
    store.manual("prod_a", "PROD");
    // Confirming the manual claim lists the connector on it and keeps its origin.
    store.run("sf-prod", "prod_a");
    assertEquals(store.claim().getOrigin(), MANUAL);
    assertEquals(holders(store.claim()), List.of("sf-prod"));

    ClaimPlan plan = store.run("sf-prod", "prod_b");

    assertEquals(plan.transition(), ClaimTransition.REJECTED);
    assertNotNull(notice(plan, ClaimNotice.Kind.REJECTED));
    assertEquals(name(store.claim().getInstance()), "prod_a");
  }

  @Test
  public void testTakeoverKeepsEveryRecipeThatDroppedItsInstance() {
    Store store = new Store();
    store.run("first", "prod_a");
    store.run("second", "prod_a");
    store.run("first", null);
    store.run("second", null);

    store.run("third", "prod_b");
    store.release("second");

    // "first" still ingests the server without an instance, so the claim must not resolve to
    // prod_b once "second" leaves.
    assertEquals(disagreeing(store.claim()), List.of("first=null"));
    assertTrue(isConflicted(store.claim()));
  }

  @Test
  public void testAReleasedHolderTakesItsServerIdentityWithIt() {
    Store store = new Store();
    store.run("first", "marketing", "aws:account:x");
    store.run("second", "marketing", "aws:account:y");
    store.release("first");

    store.run("third", "sales", "aws:account:y");

    // Both live recipes read account y: an ordinary dispute, and the established claim keeps
    // resolving.
    assertEquals(ClaimParticipants.identity(store.claim()), Set.of("aws:account:y"));
    assertTrue(isDisputed(store.claim()) && !isConflicted(store.claim()));
  }

  @Test
  public void testAClaimThatHealedIsEstablishedAgainstLaterNewcomers() {
    Store store = new Store();
    store.run("first", "prod_a");
    store.run("adhoc", null);
    store.run("third", "prod_c");
    store.release("first");
    store.run("third", "prod_c");
    assertTrue(isConflicted(store.claim()));

    store.release("adhoc");
    store.run("newcomer", "prod_d");

    assertEquals(name(store.claim().getInstance()), "prod_c");
    assertTrue(isDisputed(store.claim()) && !isConflicted(store.claim()));
  }

  @Test
  public void testConflictHealsWhenTheOtherRecipeStopsIngestingTheServer() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("other", "prod_b");

    ClaimPlan plan = store.release("other");

    assertEquals(plan.transition(), ClaimTransition.RELEASE);
    assertEquals(disagreeing(store.claim()), List.of());
    assertEquals(store.claim().getState(), DataPlatformConnectionClaimState.ACTIVE);
    assertFalse(isConflicted(store.claim()));
  }

  @Test
  public void testUnclaimKeepsTheRecipesThatStillDisagree() {
    Store store = new Store();
    store.run("other", "prod_b");
    store.manual("prod_a", "PROD");

    store.unclaim();
    store.run("next", "prod_c");

    // "other" is the only recipe left, so the claim is its own again and a newcomer cannot take
    // it over.
    assertEquals(name(store.claim().getInstance()), "prod_b");
    assertEquals(holders(store.claim()), List.of("other"));
    assertEquals(disagreeing(store.claim()), List.of("next=prod_c"));
    assertFalse(isConflicted(store.claim()));
  }

  @Test
  public void testUnclaimHandsTheClaimToTheRecipesThatAllUseAnotherInstance() {
    Store store = new Store();
    store.runIn("one", "prod_b", "DEV", "server:x");
    store.runIn("two", "prod_b", "DEV", "server:x");
    store.manual("prod_a", "PROD");

    ClaimPlan plan = store.unclaim();

    assertEquals(plan.transition(), ClaimTransition.MOVE);
    assertEquals(name(store.claim().getInstance()), "prod_b");
    assertEquals(holders(store.claim()), List.of("one", "two"));
    assertEquals(store.claim().getState(), DataPlatformConnectionClaimState.ACTIVE);
    assertEquals(ClaimPlanner.envOf(store.claim()), "DEV");
    assertFalse(isDisputed(store.claim()));
  }

  @Test
  public void testUnclaimWithdrawsAClaimItsRecipesDoNotAgreeOn() {
    for (String second : java.util.Arrays.asList("prod_c", null)) {
      Store store = new Store();
      store.run("one", "prod_b");
      store.run("two", second);
      store.manual("prod_a", "PROD");

      store.unclaim();

      assertEquals(store.claim().getState(), DataPlatformConnectionClaimState.WITHDRAWN);
      assertFalse(store.claim().hasInstance());
      assertEquals(store.claim().getParticipants().size(), 2);
    }
  }

  @Test
  public void testARetiredClaimKeepsItsEnvWhileItsInstanceStillResolves() {
    Store store = new Store();
    store.runIn("sf-dev", "dev_a", "DEV", "server:x");

    store.release("sf-dev");

    // A retired claim still resolves its instance, and an alias to it resolves the same way: with
    // no env the consumer's default PROD would replace the DEV its tables were ingested with.
    assertEquals(store.claim().getState(), RETIRED);
    assertEquals(name(store.claim().getInstance()), "dev_a");
    assertEquals(ClaimPlanner.envOf(store.claim()), "DEV");
  }

  @Test
  public void testConflictStaysWhenTheClaimantStopsUntilTheOtherTakesOver() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("other", "prod_b");

    assertEquals(store.release("sf-prod").transition(), ClaimTransition.RETIRE);
    DataPlatformConnectionInfo retired = store.claim();
    ClaimPlan taken = store.run("other", "prod_b");

    // Retired, but other still disagrees: it must not resolve to prod_a meanwhile.
    assertEquals(retired.getState(), RETIRED);
    assertTrue(isConflicted(retired));
    assertEquals(name(store.claim().getInstance()), "prod_b");
    assertEquals(holders(store.claim()), List.of("other"));
    assertEquals(disagreeing(store.claim()), List.of());
    assertEquals(taken.transition(), ClaimTransition.MOVE);
  }

  @Test
  public void testAManualClaimResolvesDespiteDisagreeingRecipes() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("other", "prod_b");

    store.manual("prod_a", "PROD");

    assertEquals(store.claim().getOrigin(), MANUAL);
    assertFalse(isConflicted(store.claim()));
  }

  @Test
  public void testARetiredClaimIsTakenOverByAnActiveOne() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.release("sf-prod");

    ClaimPlan plan = store.run("other", "prod_b");

    assertEquals(plan.transition(), ClaimTransition.MOVE);
    assertEquals(store.claim().getState(), DataPlatformConnectionClaimState.ACTIVE);
    assertEquals(holders(store.claim()), List.of("other"));
    assertEquals(name(store.claim().getInstance()), "prod_b");
  }

  @Test
  public void testConnectorWithAnotherEnvKeepsAnActiveManualClaimsEnv() {
    Store store = new Store();
    store.manual("prod_a", "PROD");

    ClaimPlan plan = store.runIn("sf-prod", "prod_a", "DEV");

    assertEquals(ClaimPlanner.envOf(store.claim()), "PROD");
    assertEquals(store.claim().getState(), DataPlatformConnectionClaimState.ACTIVE);
    assertNotNull(notice(plan, ClaimNotice.Kind.OUTRANKED));
    assertNull(notice(plan, ClaimNotice.Kind.ENV_CONFLICT));
  }

  @Test
  public void testAnOutrankedRecipeFromAnotherServerIsWarned() {
    Store store = new Store();
    store.manual("prod_a", "PROD");
    store.runIn("a", "prod_a", "PROD", "server:x");

    ClaimPlan plan = store.runIn("b", "prod_a", "DEV", "server:y");

    assertNotNull(notice(plan, ClaimNotice.Kind.OUTRANKED));
    assertNotNull(notice(plan, ClaimNotice.Kind.SHARED_INSTANCE));
    assertEquals(ClaimPlanner.envOf(store.claim()), "PROD");
    assertEquals(holders(store.claim()), List.of("a", "b"));
  }

  @Test
  public void testAManualClaimListsEveryRecipeThatReachesItsServer() {
    Store store = new Store();
    store.manual("prod_a", "PROD");

    assertNotNull(notice(store.run("other", "prod_b"), ClaimNotice.Kind.REJECTED));
    assertEquals(store.run("adhoc", null).notices(), List.of());

    assertEquals(disagreeing(store.claim()), List.of("adhoc=null", "other=prod_b"));
    assertEquals(ClaimResolution.of(store.claim()), ClaimResolution.RESOLVES);
    assertEquals(name(store.claim().getInstance()), "prod_a");
    assertTrue(store.run("other", "prod_b").unchanged());
  }

  @Test
  public void testUnclaimingNoInstanceDoesNotLetARecipeWinADispute() {
    Store store = new Store();
    store.manual(null, null);
    store.run("sf-prod", null);
    store.run("other", "prod_b");

    store.unclaim();

    assertEquals(store.claim().getState(), DataPlatformConnectionClaimState.WITHDRAWN);

    store.run("sf-prod", "prod_a");

    // Neither recipe's instance ever resolved, so neither wins.
    assertEquals(ClaimResolution.of(store.claim()), ClaimResolution.CONFLICTED);
  }

  @Test
  public void testUnclaimGoesByWhatEachRecipeLastReportedWhilePinned() {
    Store store = new Store();
    store.run("sf-prod", "prod_x");
    store.manual("prod_a", "PROD");

    store.runIn("sf-prod", "prod_a", "DEV");
    store.unclaim();

    assertEquals(name(store.claim().getInstance()), "prod_a");
    assertEquals(ClaimPlanner.envOf(store.claim()), "DEV");

    store.manual("prod_a", null);
    store.run("sf-prod", "prod_y");
    store.unclaim();

    assertEquals(name(store.claim().getInstance()), "prod_y");
    assertEquals(holders(store.claim()), List.of("sf-prod"));
  }

  @Test
  public void testAManualClaimKeepsItsEnvWhenItPromotesAConflict() {
    Store store = new Store();
    store.runIn("a", "prod_b", "PROD", "server:x");
    store.runIn("b", "prod_a", "DEV", "server:x");

    store.manual("prod_a", "PROD");

    assertEquals(store.claim().getOrigin(), MANUAL);
    assertTrue(holders(store.claim()).contains("b"));
    assertEquals(ClaimPlanner.envOf(store.claim()), "PROD");
  }

  @Test
  public void testAManualClaimWithoutEnvIsNotReportedAsAnEnvConflict() {
    Store store = new Store();
    store.manual("prod_a", null);

    ClaimPlan plan = store.runIn("sf-prod", "prod_a", "PROD");

    assertNull(ClaimPlanner.envOf(store.claim()));
    assertEquals(holders(store.claim()), List.of("sf-prod"));
    assertNotNull(notice(plan, ClaimNotice.Kind.OUTRANKED));
    assertNull(notice(plan, ClaimNotice.Kind.ENV_CONFLICT));
  }

  @Test
  public void testAManualClaimStaysActiveWhenItsConnectorMovesOn() {
    Store store = new Store();
    store.manual("prod_a", "PROD");
    store.run("sf-prod", "prod_a");

    ClaimPlan plan = store.release("sf-prod");

    assertEquals(plan.transition(), ClaimTransition.RELEASE);
    assertEquals(store.claim().getState(), DataPlatformConnectionClaimState.ACTIVE);
    assertEquals(holders(store.claim()), List.of());
    // Still active, so another connector cannot take it over.
    assertEquals(store.run("other", "prod_b").transition(), ClaimTransition.REJECTED);
  }

  @Test
  public void testEachRunOnAManualClaimIsDecidedAsOneTransition() {
    Store pinned = new Store();
    pinned.manual("prod_a", "DEV");

    assertEquals(plan(pinned, "prod_b"), ClaimTransition.REJECTED);
    assertEquals(plan(pinned, "prod_a"), ClaimTransition.JOIN);
    assertEquals(plan(pinned, null), ClaimTransition.CONFLICT);
  }

  @Test
  public void testReleasingAWithdrawnClaimDoesNotRetireItAgain() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("sf-prod", null);
    store.run("other", null);

    assertEquals(store.release("other").transition(), ClaimTransition.RELEASE);
  }

  @Test
  public void testReleasingAPipelineNotOnTheClaimDoesNothing() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");

    assertEquals(store.release("other").transition(), ClaimTransition.NOTHING);
    assertEquals(
        ClaimPlanner.planRelease(
                store.stored, "sf-prod", Set.of(UrnUtils.getUrn("urn:li:dataPlatform:mysql")))
            .transition(),
        ClaimTransition.NOTHING);
    assertEquals(
        ClaimPlanner.planRelease(store.stored, "sf-prod", Set.of(PLATFORM)).transition(),
        ClaimTransition.RETIRE);
  }

  @Test
  public void testAManualClaimKeepsAnEstablishedClaimEstablished() {
    Store store = new Store();
    store.run("sf-prod", "prod_a");
    store.run("other", "prod_b");

    store.manual("prod_a", "PROD");

    assertEquals(store.claim().getOrigin(), MANUAL);
    assertTrue(store.claim().isEstablished());
    assertEquals(disagreeing(store.claim()), List.of("other=prod_b"));
  }

  @Test
  public void testAManualClaimListsTheRecipesItMovesOffWithTheirEnv() {
    Store store = new Store();
    store.runIn("sf-prod", "prod_a", "DEV");

    store.manual("prod_b", null);

    assertEquals(holders(store.claim()), List.of());
    assertEquals(ClaimParticipants.disagreeing(store.claim()).get(0).getEnv(), "DEV");
  }

  @Test
  public void testAnActiveManualClaimIsOnlyReplacedAfterItIsRemoved() {
    Store store = new Store();
    store.manual("prod_a", "PROD");

    assertEquals(store.manual("prod_b", "PROD").transition(), ClaimTransition.REJECTED);
    assertEquals(store.manual("prod_a", "DEV").transition(), ClaimTransition.REJECTED);
    assertTrue(store.manual("prod_a", null).unchanged());
    assertEquals(name(store.claim().getInstance()), "prod_a");
  }

  @Test
  public void testUnclaimHandsTheClaimBackInPlace() {
    Store store = new Store();
    store.run("pipeline-a", "orders_prod");
    store.run("pipeline-adhoc", "orders_adhoc");
    store.manual("orders_prod", "PROD");
    assertEquals(store.claim().getOrigin(), MANUAL);

    ClaimPlan plan = store.unclaim();

    assertNotNull(plan.write());
    assertEquals(store.claim().getOrigin(), DataPlatformConnectionClaimOrigin.CONNECTOR);
    assertEquals(holders(store.claim()), List.of("pipeline-a"));
    assertEquals(disagreeing(store.claim()), List.of("pipeline-adhoc=orders_adhoc"));
    assertNotNull(notice(plan, ClaimNotice.Kind.CONFLICTED));
  }

  @Test
  public void testUnclaimKeepsEstablishedWhenTheHolderStillResolves() {
    Store store = new Store();
    store.run("pipeline-a", "orders_prod");
    store.run("pipeline-adhoc", null);
    assertTrue(isDisputed(store.claim()) && !isConflicted(store.claim()));
    store.manual("orders_prod", "PROD");

    store.unclaim();

    assertTrue(store.claim().isEstablished());
    assertTrue(isDisputed(store.claim()) && !isConflicted(store.claim()));
  }

  @Test
  public void testUnclaimKeepsTheServerEachRecipeRead() {
    Store store = new Store();
    store.run("pipeline-a", "orders_prod", "postgres:system:one");
    store.manual("orders_prod", "PROD");

    store.unclaim();

    assertEquals(
        store.claim().getParticipants().get(0).getFingerprints(), List.of("postgres:system:one"));
    assertEquals(ClaimParticipants.identity(store.claim()), Set.of("postgres:system:one"));
  }

  @Test
  public void testUnclaimOfAClaimNoRecipeHoldsWithdrawsIt() {
    Store store = new Store();
    store.manual("lb_prod", "PROD");

    ClaimPlan plan = store.unclaim();

    // A withdrawn claim resolves like no claim, and the next recipe's run takes it over. It is
    // a versioned write, so a recipe that joins meanwhile is not lost as with a delete.
    assertEquals(plan.transition(), ClaimTransition.WITHDRAW);
    assertNotNull(plan.write());
    assertFalse(store.stored.hasInstance());
    assertEquals(store.stored.getState(), DataPlatformConnectionClaimState.WITHDRAWN);
    assertEquals(store.stored.getOrigin(), DataPlatformConnectionClaimOrigin.CONNECTOR);
    assertTrue(store.stored.getParticipants().isEmpty());

    store.run("sf-prod", "prod_a");
    assertEquals(store.stored.getInstance(), ClaimFixtures.instance("prod_a"));
    assertEquals(store.stored.getState(), DataPlatformConnectionClaimState.ACTIVE);
  }

  @Test
  public void testUnclaimRefusesAConnectorClaimOrNone() {
    Store store = new Store();
    assertEquals(ClaimPlanner.planUnclaim(null).transition(), ClaimTransition.REJECTED);
    store.run("pipeline-a", "orders_prod");

    ClaimPlan plan = ClaimPlanner.planUnclaim(store.stored);

    assertEquals(plan.transition(), ClaimTransition.REJECTED);
    assertNotNull(notice(plan, ClaimNotice.Kind.REJECTED));
  }

  private static ClaimTransition plan(Store store, String instance) {
    return ClaimPlanner.planConnectorClaim(
            ClaimFixtures.intent(instance, "PROD"), store.stored, reporter("sf-prod"))
        .transition();
  }
}
