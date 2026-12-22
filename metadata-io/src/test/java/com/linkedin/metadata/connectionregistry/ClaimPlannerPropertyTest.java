package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.connectionregistry.ClaimFixtures.instance;
import static com.linkedin.metadata.connectionregistry.ClaimParticipants.isConflicted;
import static com.linkedin.metadata.connectionregistry.ClaimParticipants.isDisputed;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.metadata.connectionregistry.ClaimFixtures.Store;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Generated sequences of recipe runs, releases, manual claims and their removal on one connection,
 * checked against what the claim must say after every step. A recipe runs with an instance (or
 * none), an env, and the server it read: one fingerprint, two overlapping ones, or none when it
 * could not read its server. After each step the claim must list every recipe it has seen exactly
 * once, with the instance and server that recipe last reported. On an address several servers share
 * it must never resolve while a recipe that disagrees reads a server none of its holders read; on
 * any other address an established claim resolves whatever server the others report.
 */
public class ClaimPlannerPropertyTest {

  private static final List<String> PIPELINES = List.of("p1", "p2", "p3", "p4");
  private static final List<String> INSTANCES =
      Arrays.asList("marketing", "sales", "finance", null);
  private static final Map<String, List<String>> SERVERS =
      Map.of(
          "x", List.of("aws:account:x"),
          "y", List.of("aws:account:y"),
          "z", List.of("aws:account:z"),
          "xz", List.of("aws:account:x", "aws:account:z"),
          "unreadable", List.of());
  private static final List<String> SERVER_NAMES = SERVERS.keySet().stream().sorted().toList();

  private sealed interface Step permits Run, Release, Manual, Unclaim {}

  private record Run(String pipeline, @Nullable String instance, String server, String env)
      implements Step {}

  private record Release(String pipeline) implements Step {}

  private record Manual(@Nullable String instance) implements Step {}

  private record Unclaim() implements Step {}

  /** What one recipe last reported: the claim must say the same. */
  private record Seen(@Nullable Urn instance, Set<String> servers, String env) {}

  @DataProvider(name = "seeds")
  public static Object[][] seeds() {
    return IntStream.range(0, 2000).mapToObj(seed -> new Object[] {seed}).toArray(Object[][]::new);
  }

  @Test(dataProvider = "seeds")
  public void testAClaimReflectsEveryRecipeAndNeverResolvesForAnotherServer(int seed) {
    check(generate(new Random(seed)));
  }

  // Sequences found in review, kept so they run whatever the generator draws.

  @Test
  public void testARecipeRejoiningWithAnUnreadableServerKeepsItsLastKnownOne() {
    check(
        List.of(
            new Run("p1", "marketing", "x", "PROD"),
            new Run("p2", "sales", "y", "PROD"),
            new Run("p2", "marketing", "unreadable", "PROD"),
            new Run("p2", "sales", "unreadable", "PROD")));
  }

  @Test
  public void testTheHolderMovingOntoAnotherServersInstanceIsWarned() {
    check(
        List.of(
            new Run("p1", "finance", "x", "PROD"),
            new Run("p2", "marketing", "y", "PROD"),
            new Run("p1", "marketing", "x", "PROD")));
  }

  @Test
  public void testTwoRecipesOnEachOfTwoServersAreEveryOneWarned() {
    check(
        List.of(
            new Run("p1", "marketing", "x", "PROD"),
            new Run("p2", "marketing", "x", "PROD"),
            new Run("p3", "marketing", "y", "PROD"),
            new Run("p4", "marketing", "y", "PROD"),
            new Run("p1", "marketing", "x", "PROD")));
  }

  @Test
  public void testADisputeOnOneOfTheClaimsServersKeepsItResolving() {
    Store store = new Store(ClaimFixtures.SHARED_NAMESPACE);
    for (Step step :
        List.of(
            new Run("a", "marketing", "x", "PROD"),
            new Run("b", "marketing", "y", "PROD"),
            new Run("c", "sales", "y", "PROD"))) {
      apply(store, step);
    }
    // C reads B's server: an ordinary dispute, and the established claim resolves.
    assertTrue(isDisputed(store.claim()) && !isConflicted(store.claim()));

    apply(store, new Release("b"));

    // Without B, C reads a server no holder reads: no recipe wins.
    assertTrue(isConflicted(store.claim()));
  }

  private static List<Step> generate(Random random) {
    List<Step> steps = new ArrayList<>();
    int size = 1 + random.nextInt(12);
    for (int i = 0; i < size; i++) {
      switch (random.nextInt(4)) {
        case 0 ->
            steps.add(
                new Run(
                    pick(random, PIPELINES),
                    pick(random, INSTANCES),
                    pick(random, SERVER_NAMES),
                    random.nextBoolean() ? "PROD" : "DEV"));
        case 1 -> steps.add(new Release(pick(random, PIPELINES)));
        case 2 -> steps.add(new Manual(pick(random, INSTANCES)));
        default -> steps.add(new Unclaim());
      }
    }
    return steps;
  }

  private static <T> T pick(Random random, List<T> values) {
    return values.get(random.nextInt(values.size()));
  }

  private static ClaimPlan apply(Store store, Step step) {
    if (step instanceof Release release) {
      return store.release(release.pipeline());
    }
    if (step instanceof Run run) {
      return store.runIn(run.pipeline(), run.instance(), run.env(), fingerprints(run.server()));
    }
    if (step instanceof Manual manual) {
      return store.manual(manual.instance(), "PROD");
    }
    return store.unclaim();
  }

  private static String[] fingerprints(String server) {
    return SERVERS.get(server).toArray(String[]::new);
  }

  private static void check(List<Step> steps) {
    check(steps, false);
    check(steps, true);
  }

  private static void check(List<Step> steps, boolean sharedAddress) {
    Store store =
        new Store(sharedAddress ? ClaimFixtures.SHARED_NAMESPACE : ClaimFixtures.NAMESPACE);
    Map<String, Seen> seen = new HashMap<>();
    Urn lastClaimed = null;
    String lastEnv = null;

    for (Step step : steps) {
      DataPlatformConnectionInfo before =
          store.stored == null ? null : ClaimPlanner.copy(store.stored);
      ClaimPlan plan = apply(store, step);
      DataPlatformConnectionInfo info = store.stored;
      String context = steps + " -> " + info;
      if (info == null) {
        // Nothing was claimed yet, and a release or a run with no instance creates nothing.
        assertNull(before, context);
        assertFalse(step instanceof Manual, context);
        assertTrue(!(step instanceof Run run) || run.instance() == null, context);
        continue;
      }

      boolean manual = info.getOrigin() == DataPlatformConnectionClaimOrigin.MANUAL;
      Urn claimed = ClaimPlanner.instanceOf(info);
      if (step instanceof Release release) {
        seen.remove(release.pipeline());
      } else if (step instanceof Run run) {
        if (manual && !Objects.equals(instance(run.instance()), claimed)) {
          // A manual claim outranks the recipe. One that held the claim is released; one already
          // listed as disagreeing keeps its entry until the claim is handed back.
          if (before != null && ClaimParticipants.claimants(before).contains(run.pipeline())) {
            seen.remove(run.pipeline());
          }
        } else if (manual
            && run.instance() != null
            && !run.env().equals(ClaimPlanner.envOf(info))) {
          // Confirming a manual claim on another env would clear the env an operator set: the
          // write is skipped and reported, and the claim is unchanged.
        } else {
          Seen last = seen.get(run.pipeline());
          Set<String> servers = new HashSet<>(SERVERS.get(run.server()));
          if (servers.isEmpty() && last != null) {
            servers = last.servers();
          }
          seen.put(run.pipeline(), new Seen(instance(run.instance()), servers, run.env()));
        }
      }

      List<String> claimedBy = ClaimParticipants.claimants(info);
      Map<String, DataPlatformConnectionParticipant> conflicts = new HashMap<>();
      ClaimParticipants.disagreeing(info).forEach(p -> conflicts.put(p.getPipeline(), p));
      Map<String, Set<String>> holders = new HashMap<>();
      for (DataPlatformConnectionParticipant p : info.getParticipants()) {
        if (Objects.equals(p.hasInstance() ? p.getInstance() : null, claimed)) {
          holders.put(p.getPipeline(), new HashSet<>(p.getFingerprints()));
        }
      }

      // Every recipe seen is listed exactly once, with what it last reported.
      List<String> pipelines =
          info.getParticipants().stream()
              .map(DataPlatformConnectionParticipant::getPipeline)
              .toList();
      assertEquals(pipelines.size(), new HashSet<>(pipelines).size(), context);
      assertEquals(new HashSet<>(pipelines), seen.keySet(), context);
      for (Map.Entry<String, Seen> entry : seen.entrySet()) {
        Seen last = entry.getValue();
        if (claimedBy.contains(entry.getKey())) {
          assertEquals(last.instance(), claimed, context);
          assertEquals(holders.getOrDefault(entry.getKey(), Set.of()), last.servers(), context);
        } else {
          DataPlatformConnectionParticipant conflict = conflicts.get(entry.getKey());
          assertEquals(
              conflict.hasInstance() ? conflict.getInstance() : null, last.instance(), context);
          assertEquals(new HashSet<>(conflict.getFingerprints()), last.servers(), context);
        }
      }

      // The claim's server is what its holders read.
      Set<String> identity = new HashSet<>();
      holders.values().forEach(identity::addAll);
      if (manual) {
        assertFalse(isConflicted(info), context);
        continue;
      }

      // A connector claim's env is the one every holder reported, and none while they differ; a
      // withdrawn claim (no instance) carries none. A claim whose last holder left still resolves
      // its instance, so it keeps the env it had.
      Set<String> envs = new HashSet<>();
      claimedBy.forEach(p -> envs.add(seen.get(p).env()));
      String expectedEnv;
      if (claimed == null) {
        expectedEnv = null;
      } else if (claimedBy.isEmpty()) {
        expectedEnv = Objects.equals(claimed, lastClaimed) ? lastEnv : null;
      } else {
        expectedEnv = envs.size() == 1 ? envs.iterator().next() : null;
      }
      assertEquals(ClaimPlanner.envOf(info), expectedEnv, context);
      lastClaimed = claimed;
      lastEnv = expectedEnv;

      // On a shared address, never resolve while a recipe that disagrees reads a server no holder
      // reads.
      boolean onAnotherServer =
          sharedAddress
              && !identity.isEmpty()
              && conflicts.values().stream()
                  .anyMatch(
                      c ->
                          !c.getFingerprints().isEmpty()
                              && Collections.disjoint(c.getFingerprints(), identity));
      if (onAnotherServer) {
        assertTrue(isConflicted(info), context);
      }
      if (conflicts.isEmpty()) {
        assertFalse(isConflicted(info), context);
      }
      assertEquals(isDisputed(info), !conflicts.isEmpty(), context);

      // Any other dispute does not turn off an established claim: a newcomer cannot take away a
      // working instance, and one that was off because the address named two servers resolves again
      // once it names one.
      if (before != null
          && before.getOrigin() != DataPlatformConnectionClaimOrigin.MANUAL
          && Objects.equals(ClaimPlanner.instanceOf(before), claimed)
          && info.getState() == DataPlatformConnectionClaimState.ACTIVE
          && Boolean.TRUE.equals(before.isEstablished())
          && before.getState() == DataPlatformConnectionClaimState.ACTIVE
          && !onAnotherServer) {
        assertFalse(isConflicted(info), context);
      }

      // Removing a manual claim leaves it to the recipes that agree, or to nobody.
      if (step instanceof Unclaim
          && before != null
          && before.getOrigin() == DataPlatformConnectionClaimOrigin.MANUAL) {
        assertTrue(claimed == null || !claimedBy.isEmpty(), context);
      }

      // A holder is warned exactly when another holder reads a different server.
      if (step instanceof Run run && run.instance() != null && claimedBy.contains(run.pipeline())) {
        Set<String> own = holders.getOrDefault(run.pipeline(), Set.of());
        boolean expected =
            !own.isEmpty()
                && holders.entrySet().stream()
                    .anyMatch(
                        e ->
                            !e.getKey().equals(run.pipeline())
                                && !e.getValue().isEmpty()
                                && Collections.disjoint(own, e.getValue()));
        assertEquals(
            ClaimFixtures.notice(plan, ClaimNotice.Kind.SHARED_INSTANCE) != null,
            expected,
            context);
      }
    }
    assertNotNull(steps);
  }
}
