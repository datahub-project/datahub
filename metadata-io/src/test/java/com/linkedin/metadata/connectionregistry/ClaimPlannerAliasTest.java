package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.connectionregistry.ClaimFixtures.NAMESPACE;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.PLATFORM;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.Store;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.claim;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.intent;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.notice;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.participant;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.reporter;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipantArray;
import java.util.List;
import org.testng.annotations.Test;

public class ClaimPlannerAliasTest {

  private static final String ALIAS_NAMESPACE = "postgres://pg-lb.internal:5432";
  private static final Urn ALIAS = UrnUtils.getUrn("urn:li:dataPlatformConnection:alias");
  private static final Urn TARGET = UrnUtils.getUrn("urn:li:dataPlatformConnection:target");
  private static final Urn OTHER_TARGET = UrnUtils.getUrn("urn:li:dataPlatformConnection:other");

  private static DataPlatformConnectionInfo target() {
    return claim(
        "prod_a", DataPlatformConnectionClaimOrigin.CONNECTOR, participant("p", "prod_a", "PROD"));
  }

  private static DataPlatformConnectionInfo aliasOf(Urn target) {
    return new DataPlatformConnectionInfo()
        .setPlatform(PLATFORM)
        .setConnectionNamespace(NAMESPACE)
        .setOrigin(DataPlatformConnectionClaimOrigin.MANUAL)
        .setState(DataPlatformConnectionClaimState.ACTIVE)
        .setNormalizerVersion(ConnectionKeys.NORMALIZER_VERSION)
        .setParticipants(new DataPlatformConnectionParticipantArray())
        .setAliasOf(target);
  }

  private static ClaimPlan plan(
      Urn target, DataPlatformConnectionInfo targetInfo, DataPlatformConnectionInfo existing) {
    return ClaimPlanner.planAlias(PLATFORM, ALIAS_NAMESPACE, ALIAS, target, targetInfo, existing);
  }

  @Test
  public void testAnAliasOfAClaimIsCreatedWithoutAnInstanceOfItsOwn() {
    ClaimPlan plan = plan(TARGET, target(), null);

    assertEquals(plan.transition(), ClaimTransition.CREATE);
    DataPlatformConnectionInfo alias = plan.write();
    assertNotNull(alias);
    assertEquals(alias.getAliasOf(), TARGET);
    assertEquals(alias.getConnectionNamespace(), ALIAS_NAMESPACE);
    assertEquals(alias.getOrigin(), DataPlatformConnectionClaimOrigin.MANUAL);
    assertFalse(alias.hasInstance());
  }

  @Test
  public void testAnAliasCannotReplaceAClaimOfItsOwn() {
    assertEquals(plan(TARGET, target(), target()).transition(), ClaimTransition.REJECTED);
  }

  @Test
  public void testAnAliasCanBeAddedAgainOnceItWasRemoved() {
    DataPlatformConnectionInfo removed = ClaimPlanner.planRemoveAlias(aliasOf(TARGET)).write();
    assertNotNull(removed);

    ClaimPlan again = plan(TARGET, target(), removed);

    assertEquals(again.transition(), ClaimTransition.MOVE);
    assertEquals(again.write().getAliasOf(), TARGET);
    assertEquals(again.write().getState(), DataPlatformConnectionClaimState.ACTIVE);
  }

  @Test
  public void testAnAliasCanTakeAnUnclaimedAddressThatNoRecipePresents() {
    DataPlatformConnectionInfo unclaimed =
        claim("prod_a", DataPlatformConnectionClaimOrigin.MANUAL)
            .setState(DataPlatformConnectionClaimState.WITHDRAWN);

    assertEquals(plan(TARGET, target(), unclaimed).transition(), ClaimTransition.MOVE);
  }

  @Test
  public void testAnAliasCanTakeARetiredClaimNoRecipeIsOn() {
    // The server's recipe moved to another address and this one became a second name for it.
    Store store = new Store();
    store.run("p", "prod_a");
    store.release("p");

    ClaimPlan plan = plan(TARGET, target(), store.stored);

    assertEquals(plan.transition(), ClaimTransition.MOVE);
    assertEquals(plan.write().getAliasOf(), TARGET);
    assertFalse(plan.write().hasInstance());
  }

  @Test
  public void testAnAliasCannotTakeAnUnheldManualClaim() {
    DataPlatformConnectionInfo pinned = claim("prod_a", DataPlatformConnectionClaimOrigin.MANUAL);

    assertEquals(plan(TARGET, target(), pinned).transition(), ClaimTransition.REJECTED);
  }

  @Test
  public void testRefusalsDoNotNameAnAliasesTarget() {
    ClaimIntent claim = intent("prod_b", null);

    for (ClaimPlan refused :
        List.of(
            ClaimPlanner.planConnectorClaim(claim, aliasOf(TARGET), reporter("p")),
            ClaimPlanner.planManualClaim(claim, aliasOf(TARGET)),
            ClaimPlanner.planUnclaim(aliasOf(TARGET)),
            plan(OTHER_TARGET, aliasOf(TARGET), null))) {
      String reason = notice(refused, ClaimNotice.Kind.REJECTED);
      assertNotNull(reason);
      assertFalse(reason.contains(TARGET.toString()), reason);
    }
  }

  @Test
  public void testAnAliasCannotTakeAWithdrawnClaimARecipeStillPresents() {
    DataPlatformConnectionInfo presented =
        claim(
                null,
                DataPlatformConnectionClaimOrigin.CONNECTOR,
                participant("reporting-recipe", null, "PROD"))
            .setState(DataPlatformConnectionClaimState.WITHDRAWN);

    ClaimPlan refused = plan(TARGET, target(), presented);

    assertEquals(refused.transition(), ClaimTransition.REJECTED);
    // The operator has to know which recipe to change or release.
    String reason = notice(refused, ClaimNotice.Kind.REJECTED);
    assertTrue(reason.contains("reporting-recipe"), reason);
  }

  @Test
  public void testAnAliasMustNameAClaimOfTheSamePlatformThatIsNotAnAlias() {
    DataPlatformConnectionInfo otherPlatform =
        target().setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"));

    assertEquals(plan(TARGET, null, null).transition(), ClaimTransition.REJECTED);
    assertEquals(plan(TARGET, aliasOf(OTHER_TARGET), null).transition(), ClaimTransition.REJECTED);
    assertEquals(plan(TARGET, otherPlatform, null).transition(), ClaimTransition.REJECTED);
    assertEquals(plan(ALIAS, target(), null).transition(), ClaimTransition.REJECTED);
  }

  @Test
  public void testTheSameAliasAgainChangesNothingAndAnotherTargetMovesIt() {
    ClaimPlan same = plan(TARGET, target(), aliasOf(TARGET));
    ClaimPlan moved = plan(OTHER_TARGET, target(), aliasOf(TARGET));

    assertEquals(same.transition(), ClaimTransition.NOTHING);
    assertTrue(same.unchanged());
    assertEquals(moved.transition(), ClaimTransition.MOVE);
    assertEquals(moved.write().getAliasOf(), OTHER_TARGET);
  }

  @Test
  public void testAConnectorCannotClaimAnAliasAddress() {
    Store store = new Store();
    store.stored = aliasOf(TARGET);

    ClaimPlan plan = store.run("p", "prod_b");

    assertEquals(plan.transition(), ClaimTransition.REJECTED);
    assertNotNull(notice(plan, ClaimNotice.Kind.REJECTED));
    assertEquals(store.writes, 0);
  }

  @Test
  public void testARecipeWithoutAnInstanceLeavesAnAliasAlone() {
    Store store = new Store();
    store.stored = aliasOf(TARGET);

    ClaimPlan plan = store.run("p", null);

    assertEquals(plan.transition(), ClaimTransition.NOTHING);
    assertNull(notice(plan, ClaimNotice.Kind.REJECTED));
    assertEquals(store.writes, 0);
  }

  @Test
  public void testAManualClaimDoesNotReplaceAnAlias() {
    Store store = new Store();
    store.stored = aliasOf(TARGET);

    ClaimPlan plan = store.manual("prod_b", "PROD");

    assertEquals(plan.transition(), ClaimTransition.REJECTED);
    assertNotNull(notice(plan, ClaimNotice.Kind.REJECTED));
    assertTrue(store.stored.hasAliasOf());
  }

  @Test
  public void testUnclaimOfAnAliasIsRefused() {
    assertEquals(ClaimPlanner.planUnclaim(aliasOf(TARGET)).transition(), ClaimTransition.REJECTED);
  }

  @Test
  public void testRemovingAnAliasWithdrawsItSoARecipeCanClaimTheAddress() {
    ClaimPlan removed = ClaimPlanner.planRemoveAlias(aliasOf(TARGET));

    assertEquals(removed.transition(), ClaimTransition.WITHDRAW);
    DataPlatformConnectionInfo withdrawn = removed.write();
    assertNotNull(withdrawn);
    assertFalse(withdrawn.hasAliasOf());
    assertFalse(withdrawn.hasInstance());
    assertEquals(withdrawn.getState(), DataPlatformConnectionClaimState.WITHDRAWN);
    assertEquals(withdrawn.getOrigin(), DataPlatformConnectionClaimOrigin.CONNECTOR);

    Store store = new Store();
    store.stored = withdrawn;
    store.run("p", "prod_b");
    assertEquals(ClaimPlanner.instanceOf(store.stored), ClaimFixtures.instance("prod_b"));
  }

  @Test
  public void testOnlyAnAliasCanBeRemovedAsOne() {
    assertEquals(ClaimPlanner.planRemoveAlias(null).transition(), ClaimTransition.REJECTED);
    ClaimPlan notAnAlias = ClaimPlanner.planRemoveAlias(target());
    assertEquals(notAnAlias.transition(), ClaimTransition.REJECTED);
    assertNull(notAnAlias.write());
  }
}
