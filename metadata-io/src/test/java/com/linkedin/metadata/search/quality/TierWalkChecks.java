package com.linkedin.metadata.search.quality;

import io.datahubproject.test.search.RankedSearchHit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;

/**
 * Grades a walk through a flood, page after page, against the tiers its catalog was written in. A
 * result's tier comes from the catalog, not from its score. The walk holds when no result repeats,
 * every result is an asset of the flood, a result is never in a better tier than the one before it,
 * and a tier starts only after every asset of the tiers above it has been returned. A walk of the
 * whole flood also returns every asset.
 */
public final class TierWalkChecks {
  private TierWalkChecks() {}

  /** One tier of a flood: its name and the assets written for it. */
  public record Tier(@Nonnull String name, @Nonnull Set<String> urns) {}

  /**
   * @param hits the walk's results, in the order returned
   * @param tiers the flood's tiers, best first
   * @param pageSize used to say where in the walk a failure is
   * @param wholeFlood whether the walk went on until the engine had no more results
   * @return one line per failure, empty when the walk holds
   */
  @Nonnull
  public static List<String> failures(
      @Nonnull List<RankedSearchHit> hits,
      @Nonnull List<Tier> tiers,
      int pageSize,
      boolean wholeFlood) {
    Map<String, Integer> tierOf = new HashMap<>();
    for (int tier = 0; tier < tiers.size(); tier++) {
      for (String urn : tiers.get(tier).urns()) {
        tierOf.put(urn, tier);
      }
    }
    List<String> failures = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    int[] returned = new int[tiers.size()];
    int current = 0;
    RankedSearchHit before = null;
    for (int position = 0; position < hits.size(); position++) {
      RankedSearchHit hit = hits.get(position);
      String where = place(position, pageSize) + " " + describe(hit);
      Integer tier = tierOf.get(hit.getUrn());
      if (!seen.add(hit.getUrn())) {
        failures.add("repeated: " + where);
      } else if (tier == null) {
        failures.add("not an asset of the flood: " + where);
      } else {
        if (tier < current) {
          failures.add(
              String.format(
                  "tier '%s' after tier '%s': %s, after %s",
                  tiers.get(tier).name(),
                  tiers.get(current).name(),
                  where,
                  before == null ? "nothing" : describe(before)));
        }
        for (int above = current; above < tier; above++) {
          if (returned[above] < tiers.get(above).urns().size()) {
            failures.add(
                String.format(
                    "tier '%s' starts with %d of %d assets of tier '%s' returned: %s",
                    tiers.get(tier).name(),
                    returned[above],
                    tiers.get(above).urns().size(),
                    tiers.get(above).name(),
                    where));
          }
        }
        returned[tier]++;
        current = Math.max(current, tier);
        before = hit;
      }
    }
    if (wholeFlood) {
      for (int tier = 0; tier < tiers.size(); tier++) {
        if (returned[tier] < tiers.get(tier).urns().size()) {
          failures.add(
              String.format(
                  "missing: %d of %d assets of tier '%s' were returned",
                  returned[tier], tiers.get(tier).urns().size(), tiers.get(tier).name()));
        }
      }
    }
    return failures;
  }

  private static String place(int position, int pageSize) {
    return String.format(
        "page %d place %d (result %d)",
        position / pageSize + 1, position % pageSize + 1, position + 1);
  }

  private static String describe(RankedSearchHit hit) {
    return String.format("%s '%s' score %s", hit.getUrn(), hit.getName(), hit.getScore());
  }
}
