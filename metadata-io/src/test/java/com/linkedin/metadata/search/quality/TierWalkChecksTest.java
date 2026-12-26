package com.linkedin.metadata.search.quality;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.search.quality.TierWalkChecks.Tier;
import io.datahubproject.test.search.RankedSearchHit;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.testng.annotations.Test;

public class TierWalkChecksTest {
  private static final List<Tier> TIERS =
      List.of(new Tier("exact", Set.of("a", "b")), new Tier("prefix", Set.of("c", "d", "e")));

  @Test
  public void testOrderedWalkHolds() {
    assertTrue(TierWalkChecks.failures(hits("b", "a", "e", "c", "d"), TIERS, 2, true).isEmpty());
    // A walk that stops inside a tier holds when it is not the whole flood.
    assertTrue(TierWalkChecks.failures(hits("a", "b", "d"), TIERS, 2, false).isEmpty());
  }

  @Test
  public void testWalkOutOfOrderFails() {
    // A weaker tier before the stronger one is complete, then the stronger one again.
    List<String> failures = TierWalkChecks.failures(hits("a", "c", "b", "d", "e"), TIERS, 2, true);
    assertEquals(failures.size(), 2, failures.toString());
    assertTrue(failures.get(0).contains("page 1 place 2"), failures.get(0));
    assertTrue(failures.get(1).contains("page 2 place 1"), failures.get(1));
  }

  @Test
  public void testRepeatedMissingAndForeignResultsFail() {
    assertEquals(
        TierWalkChecks.failures(hits("a", "b", "c", "c", "d", "e"), TIERS, 2, true).size(), 1);
    assertEquals(TierWalkChecks.failures(hits("a", "b", "c", "d"), TIERS, 2, true).size(), 1);
    assertEquals(
        TierWalkChecks.failures(hits("a", "b", "x", "c", "d", "e"), TIERS, 2, true).size(), 1);
  }

  private static List<RankedSearchHit> hits(String... urns) {
    return Stream.of(urns)
        .map(urn -> new RankedSearchHit(urn, "dataset", urn, "", 1.0, List.of()))
        .toList();
  }
}
